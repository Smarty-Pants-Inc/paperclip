// test-budget:allow-standalone-db: holds the event writer while a turn is busy, and its server gives traces an end
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles } from "@paperclipai/db";
import type { ProviderTraceMetadata } from "@paperclipai/shared";
import { heartbeatService } from "../services/heartbeat.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
const a = randomUUID();
const b = randomUUID();
const previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
const previousHome = process.env.PAPERCLIP_HOME;
// The server reads this once, when it loads: here a trace is kept for 90 minutes. Without it a trace has no end.
const previousRetention = vi.hoisted(() => {
  const before = process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS;
  process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS = "5400000";
  return before;
});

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
  if (previousRetention === undefined) delete process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS;
  else process.env.PAPERCLIP_PROVIDER_TRACE_RETENTION_MS = previousRetention;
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
const settled = () => waitFor(async () => (await api("/instance/task-drain")).quiescent);

// What the provider's command line prints when the provider is overloaded. The server then plans its own retry.
const session = "11111111-1111-4111-8111-111111111111";
const init = JSON.stringify({ type: "system", subtype: "init", session_id: session, model: "claude-sonnet" });
const result = { type: "result", subtype: "success", is_error: false, session_id: session, result: "Done" };
const overloaded = JSON.stringify({ ...result, is_error: true,
  result: 'API Error: 529 {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}' });
// The first turn succeeds. The provider is overloaded from then on.
const command = `#!/bin/sh
cat > /dev/null
echo '${init}'
if [ ! -e "$0.ran" ]; then touch "$0.ran"; echo '${JSON.stringify(result)}'; exit 0; fi
echo '${overloaded}'
exit 1
`;

async function setup(on: boolean) {
  const companyId = randomUUID();
  await server.db.insert(companies).values({ id: companyId, name: "Update", defaultResponsibleUserId: a,
    issuePrefix: "T" + companyId.slice(0, 6).toUpperCase(), requireBoardApprovalForNewAgents: false });
  for (const principalId of [a, b]) {
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId, membershipRole: "owner", status: "active" });
  }
  const path = join(server.root, companyId);
  await writeFile(path, command, { mode: 0o700 });
  const runtimeConfig = (traced: boolean) => ({ debug: traced ? { providerTrace: "raw" } : {} });
  const { id: agentId } = await api(`/companies/${companyId}/agents`, "POST", { name: "Worker", adapterType: "process",
    adapterConfig: { command: path }, runtimeConfig: runtimeConfig(on) });
  await waitFor(async () => (await api(`/agents/${agentId}`)).lifecycleState === "ready");
  // The check of a new provider agent needs a paid account, so the ready agent gets its command line here.
  await server.db.update(agents).set({ adapterType: "claude_local", adapterConfig: { command: path, engine: "cli" } }).where(eq(agents.id, agentId));
  const { id: issueId } = await api(`/companies/${companyId}/issues`, "POST", { title: "Answer me", status: "backlog", assigneeAgentId: agentId });
  const setting = `agent:${agentId}:debug-setting`;
  const runs = () => server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(heartbeatRuns.createdAt);
  return {
    companyId, agentId, issueId, setting, runs,
    comment: async () => (await api(`/issues/${issueId}/comments`, "POST", { body: "Please answer this" })).id as string,
    // The ledger's "Rerun with raw trace" names the task, never a message.
    press: (user: typeof a) => api(`/agents/${agentId}/wakeup`, "POST", { source: "on_demand", triggerDetail: "manual", reason: "rerun_with_provider_trace",
      payload: { issueId, taskId: issueId, taskKey: issueId }, debug: { providerTrace: "raw" } }, user),
    setTracing: (traced: boolean) => api(`/agents/${agentId}`, "PATCH", { runtimeConfig: runtimeConfig(traced) }),
    states: (...expected: string[]) => expect.poll(async () => (await runs()).map(r => r.status), { timeout: 30_000 }).toEqual(expected),
    /** Who has the run's trace, whom the activity names, and how long it says that the trace is kept. */
    async shown(runId: string) {
      const [trace]: ProviderTraceMetadata[] = await api(`/companies/${companyId}/provider-traces?runIds=${runId}`);
      const activity: Array<{ runId: string; action: string; actorType: string; actorId: string; createdAt: string; details: { retentionHours: number | null } }> =
        await api(`/companies/${companyId}/activity?entityType=heartbeat_run`);
      const entries = activity.filter(x => x.runId === runId && x.action === "provider_trace.capture_requested");
      const shown = { trace: trace?.requestedBy ?? null, activity: entries.map(x => [x.actorType, x.actorId]), hours: entries.map(x => x.details.retentionHours) };
      console.info("UPDATE_PROOF", JSON.stringify({ runId, ...shown, end: trace?.expiresAt }));
      return { ...shown, end: trace && String(trace.expiresAt), traceAt: trace && String(trace.createdAt), saidAt: entries[0]?.createdAt };
    },
  };
}

type Setup = Awaited<ReturnType<typeof setup>>;
const byPerson = (user: string) => ({ trace: user, activity: [["user", user]] });
const bySetting = (t: Setup) => ({ trace: t.setting, activity: [["system", "system"]] });
const none = { trace: null, activity: [] };

// Read from the database of a server at fe17c7e7 that stopped for an update while its agent was busy with a turn: what
// it had saved for one more message of A, and for the same after B pressed "Rerun with raw trace". The agent's trace
// setting was on. Nothing but the ids is replaced.
const savedByOldServer = ({ issueId, agentId }: Setup, commentId: string) => ({
  message: { issueId, mutation: "comment", commentId, interactionOrigin: { actorId: a, actorType: "user" }, _paperclipWakeContext: {
    debug: { providerTrace: "raw" }, source: "issue.comment", taskId: issueId, issueId, taskKey: issueId, commentId, wakeReason: "issue_commented",
    wakeSource: "automation", wakeCommentId: commentId, wakeCommentIds: [commentId], wakeTriggerDetail: "system",
    providerTraceRequestedBy: `agent:${agentId}:debug-setting`, providerTraceRequestSource: "agent_debug_setting" } },
  pressed: { taskId: issueId, issueId, taskKey: issueId, mutation: "comment", commentId, manualUserWake: true,
    interactionOrigin: { actorId: b, actorType: "user" }, _paperclipWakeContext: {
      debug: { providerTrace: "raw" }, source: "issue.comment", taskId: issueId, actorId: b, issueId, taskKey: issueId, commentId,
      wakeReason: "rerun_with_provider_trace", wakeSource: "on_demand", triggeredBy: "board", wakeReasons: ["issue_commented", "rerun_with_provider_trace"],
      resumeIntent: true, wakeCommentId: commentId, wakeCommentIds: [commentId], forceFreshSession: false, responsibleUserId: b,
      wakeTriggerDetail: "manual", originIdentityContextId: null, providerTraceRequestedBy: b, providerTraceRequestSource: "agent_debug_setting" } },
});

it.each([
  { saved: "pressed", on: false }, { saved: "pressed", on: true }, { saved: "message", on: false }, { saved: "message", on: true },
] as const)("takes over what an older server saved, and its retry: $saved, setting on=$on at the retry", async ({ saved, on }) => {
  const t = await setup(true);
  const receipt = and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"));
  await server.db.transaction(async tx => {
    // The first turn stops at its first event, so the second message has to wait.
    await tx.execute(sql`lock table heartbeat_run_events in share mode`);
    await t.comment();
    await waitFor(async () => (await tx.execute(sql`select 1 from pg_locks where relation = 'heartbeat_run_events'::regclass
      and mode = 'RowExclusiveLock' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length > 0);
    const message = await t.comment();
    await waitFor(async () => (await server.db.select().from(agentWakeupRequests).where(receipt)).length === 1);
    await server.db.update(agentWakeupRequests).set({ payload: savedByOldServer(t, message)[saved] }).where(receipt);
  });
  await t.states("succeeded", "failed", "scheduled_retry");
  await settled();
  const [, first, retry] = await t.runs();
  if (!on) await t.setTracing(false);
  const heartbeat = heartbeatService(server.db);
  await heartbeat.promoteDueScheduledRetries(new Date(retry!.scheduledRetryAt!.getTime() + 1));
  await heartbeat.resumeQueuedRuns();
  await t.states("succeeded", "failed", "failed", "scheduled_retry");
  await settled();
  expect.soft(await t.shown(first!.id)).toMatchObject(saved === "pressed" ? byPerson(b) : bySetting(t));
  expect.soft(await t.shown(retry!.id)).toMatchObject(saved === "pressed" ? byPerson(b) : on ? bySetting(t) : none);
}, 90_000);

it("does not report a run again that the route of an older server has reported", async () => {
  const t = await setup(false);
  await api("/instance/task-drain", "POST", {});
  const { id: runId } = await t.press(a);
  // The entry that fe17c7e7 wrote as soon as the button had put the run in the queue. It stays as it is.
  const entry = { companyId: t.companyId, actorType: "user", actorId: a, runId, action: "provider_trace.capture_requested",
    entityType: "heartbeat_run", entityId: runId, details: { mode: "raw", retentionHours: 24, maxBytes: 67_108_864 } };
  await server.db.insert(activityLog).values(entry);
  await api("/instance/task-drain", "DELETE");
  await t.states("succeeded");
  await settled();
  expect(await t.shown(runId)).toMatchObject({ ...byPerson(a), hours: [24] });
}, 90_000);

it("reports the end that the trace has", async () => {
  const t = await setup(false);
  const { id: runId } = await t.press(a);
  await t.states("succeeded");
  await settled();
  const shown = await t.shown(runId);
  expect(shown).toMatchObject({ ...byPerson(a), hours: [1.5] });
  // The trace was prepared right after the entry, and it ends the reported time later.
  const prepared = Date.parse(shown.end!) - shown.hours[0]! * 3_600_000;
  expect(prepared).toBeGreaterThanOrEqual(Date.parse(shown.saidAt!));
  expect(prepared).toBeLessThanOrEqual(Date.parse(shown.traceAt!));
}, 90_000);

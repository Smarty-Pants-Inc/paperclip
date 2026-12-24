// test-budget:allow-standalone-db: isolated run-event lock and authenticated server for real process starts
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles } from "@paperclipai/db";
import type { ProviderTraceMetadata } from "@paperclipai/shared";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
let cookie: string;
const userId = randomUUID();
const previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
const previousHome = process.env.PAPERCLIP_HOME;

beforeAll(async () => {
  process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  server = await startRunnerApiTestServer({ humanSessions: true });
  process.env.PAPERCLIP_HOME = server.root;
  await server.db.insert(authUsers).values({ id: userId, name: "Trace admin", email: "admin@example.test",
    emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await server.db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
  cookie = await server.humanSession(userId);
}, 90_000);

afterAll(async () => {
  if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
  else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = previousHome;
  await server?.close();
});

async function api(path: string, method = "GET", data?: unknown) {
  const res = await fetch(`${server.apiUrl}/api${path}`, {
    method, headers: { cookie, origin: server.apiUrl, "content-type": "application/json" },
    body: JSON.stringify(data),
  });
  const body = await res.json();
  if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${body.error}`);
  return body;
}

const runtimeConfig = (on: boolean) => ({ debug: on ? { providerTrace: "raw" } : {} });

/** A company of its own with one process agent that runs `script`. */
async function setup(script: string, traced: boolean) {
  const companyId = randomUUID();
  await server.db.insert(companies).values({ id: companyId, name: "Recovery", defaultResponsibleUserId: userId,
    issuePrefix: "T" + companyId.slice(0, 6).toUpperCase(), requireBoardApprovalForNewAgents: false });
  await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
    membershipRole: "owner", status: "active" });
  const command = join(server.root, companyId);
  await writeFile(command, script, { mode: 0o700 });
  const agent = await api(`/companies/${companyId}/agents`, "POST", {
    name: "Worker", adapterType: "process", adapterConfig: { command }, runtimeConfig: runtimeConfig(traced),
  });
  const runs = () => server.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    context: heartbeatRuns.contextSnapshot, dueAt: heartbeatRuns.scheduledRetryAt, wake: agentWakeupRequests.payload }).from(heartbeatRuns)
    .leftJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId))
    .where(eq(heartbeatRuns.agentId, agent.id)).orderBy(heartbeatRuns.createdAt);
  return {
    companyId, command, agent, runs,
    setTracing: (on: boolean) => api(`/agents/${agent.id}`, "PATCH", { runtimeConfig: runtimeConfig(on) }),
    states: (expected: Array<[string, string | null]>) => expect.poll(async () => (await runs()).map(r => [r.status, r.errorCode]),
      { timeout: 30_000 }).toEqual(expected),
    settled: () => expect.poll(async () => (await api("/instance/task-drain")).quiescent, { timeout: 30_000 }).toBe(true),
    /** Who asked for each run's saved trace, or null for a run that has none. The run's own fields must agree. */
    async tracedBy(name: string, ...runIds: string[]) {
      const traces: ProviderTraceMetadata[] = await api(`/companies/${companyId}/provider-traces?runIds=${runIds}`);
      const all = await runs();
      const setting = `agent:${agent.id}:debug-setting`;
      const activity: Array<{ action: string; runId: string; actorType: string; actorId: string; details: { source?: string } }> =
        await api(`/companies/${companyId}/activity?entityType=heartbeat_run`);
      return runIds.map(id => {
        const own = traces.filter(trace => trace.runId === id);
        const context = all.find(run => run.id === id)!.context as Record<string, any>;
        const requests = activity.filter(a => a.runId === id && a.action === "provider_trace.capture_requested")
          .map(a => [a.actorType, a.actorId, a.details.source ?? null]);
        console.info("TRACE_PROOF", name, JSON.stringify({ run: id, traces: own.map(t => [t.id, t.status, t.requestedBy]), requests }));
        expect(own.length).toBeLessThanOrEqual(1);
        const by = own[0]?.requestedBy ?? null;
        expect(context.debug?.providerTrace ?? null).toBe(by && "raw");
        expect(context.providerTraceRequestedBy ?? null).toBe(by);
        if (by === userId) {
          expect.soft(context.providerTraceRequestSource).not.toBe("agent_debug_setting");
          expect.soft(requests).toEqual([["user", userId, null]]);
        } else {
          expect(context.providerTraceRequestSource ?? null).toBe(by && "agent_debug_setting");
          expect.soft(requests).toEqual(by ? [["system", "system", "agent_debug_setting"]] : []);
        }
        return by === setting ? "setting" : by === userId ? "person" : by;
      });
    },
  };
}

/** Do `act`, and hold the event writer of the run it starts until `during` is done. */
async function duringFirstRun<T>(act: () => Promise<T>, during: () => Promise<unknown>) {
  return server.db.transaction(async tx => {
    await tx.execute(sql`lock table heartbeat_run_events in share mode`);
    const result = await act();
    await expect.poll(async () => (await tx.execute(sql`
      select 1 from pg_locks where relation = 'heartbeat_run_events'::regclass
        and mode = 'RowExclusiveLock' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
    `)).length, { timeout: 30_000 }).toBeGreaterThan(0);
    await during();
    return result;
  });
}

// A missing interpreter fails before provider work (ordinary exit errors need a manual retry).
const CANNOT_START = "#!/missing-interpreter\n";

it.each([
  { initial: true, next: true, silent: false },
  { initial: false, next: false, silent: false },
  { initial: true, next: false, silent: false },
  { initial: false, next: true, silent: false },
  { initial: true, next: false, silent: true },
  { initial: false, next: true, silent: true },
])("traces the next run using the agent setting ($initial -> $next, silent=$silent)", async ({ initial, next, silent }) => {
  // A successful but silent command triggers the missing-comment retry. Neither case needs another wake from the test.
  const t = await setup(silent ? "#!/bin/sh\nexit 0\n" : CANNOT_START, initial);
  const assign = () => api(`/companies/${t.companyId}/issues`, "POST", {
    title: "Process an input", status: "in_progress", assigneeAgentId: t.agent.id,
  });
  const issue = initial === next ? await assign() : await duringFirstRun(assign, () => t.setTracing(next));
  await t.states(silent ? [["succeeded", null], ["succeeded", null]] : [["failed", "adapter_failed"], ["failed", "adapter_failed"]]);
  await t.settled();
  const [first, recovered] = await t.runs();
  const reason = silent ? { retryReason: "missing_issue_comment" } : { source: "issue.continuation_recovery" };
  expect(recovered!.context).toMatchObject({ issueId: issue.id, retryOfRunId: first!.id, ...reason });
  expect(await t.tracedBy(`${initial}->${next} silent=${silent}`, first!.id, recovered!.id))
    .toEqual([initial ? "setting" : null, next ? "setting" : null]);
}, 90_000);

// What the provider's command line prints when the provider is overloaded. The server then plans its own retry.
const init = '{"type":"system","subtype":"init","session_id":"11111111-1111-4111-8111-111111111111","model":"claude-sonnet"}';
const result = { type: "result", subtype: "success", is_error: false, session_id: "11111111-1111-4111-8111-111111111111", result: "Done" };
const say = (...lines: string[]) => lines.map(line => `echo '${line}'`).join("\n");
const overloaded = JSON.stringify({ ...result, is_error: true,
  result: 'API Error: 529 {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}' });
const providerScript = (turnsBefore: 0 | 1) => `#!/bin/sh
cat > /dev/null
${turnsBefore ? `if [ ! -e "$0.ran" ]; then touch "$0.ran"\n${say(init, JSON.stringify(result))}\nexit 0; fi` : ""}
${say(init, overloaded)}
exit 1
`;

// Change the setting after dispatch has selected the agent but before it can claim the task.
async function switchDuringClaim(
  issueId: string, retryId: string, dispatch: () => Promise<unknown>, changeSetting: () => Promise<void>,
) {
  let work: Promise<unknown> | undefined;
  try {
    await server.db.transaction(async tx => {
      await tx.execute(sql`select id from issues where id = ${issueId} for update`);
      work = dispatch();
      await expect.poll(async () => (await tx.execute(sql`
        select 1 from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
      `)).length, { timeout: 30_000 }).toBeGreaterThan(0);
      await changeSetting();
      const [state] = await tx.execute(sql`select status, started_at from heartbeat_runs where id = ${retryId}`);
      expect(state).toMatchObject({ status: "queued", started_at: null });
    });
  } finally {
    await work;
  }
}

it.each([
  { input: "comment", initial: true, next: false },
  { input: "comment", initial: false, next: true },
  { input: "trace", initial: false, next: false },
  { input: "trace", initial: true, next: true },
  { input: "comment trace", busy: true, initial: true, next: false },
  { input: "trace comment", busy: true, initial: true, next: false },
  { input: "comment trace comment", busy: true, initial: true, next: false },
  { input: "trace comment", busy: true, initial: false, next: false },
  { input: "trace comment", busy: true, initial: true, next: true },
  { input: "comment", busy: true, initial: true, next: false },
  { input: "comment", initial: false, dispatch: true, next: false },
  { input: "comment", initial: true, dispatch: false, next: true },
  { input: "comment", initial: true, dispatch: true, next: false },
  { input: "comment", initial: false, dispatch: false, next: true },
])("traces an overload and its retry: $input, busy=$busy, initial=$initial, dispatch=$dispatch, claim=$next", async row => {
  const { input, initial, next } = row;
  const busy = "busy" in row && row.busy;
  const dispatch = "dispatch" in row ? row.dispatch : undefined;
  const t = await setup(providerScript(busy ? 1 : 0), initial);
  await expect.poll(async () => (await api(`/agents/${t.agent.id}`)).lifecycleState, { timeout: 30_000 }).toBe("ready");
  // The check of a new provider agent needs a paid account, so the ready agent gets its command line here.
  await server.db.update(agents).set({ adapterType: "claude_local", adapterConfig: { command: t.command, engine: "cli" } })
    .where(eq(agents.id, t.agent.id));
  const issue = await api(`/companies/${t.companyId}/issues`, "POST", { title: "Answer me", status: "backlog", assigneeAgentId: t.agent.id });
  const comment = () => api(`/issues/${issue.id}/comments`, "POST", { body: "Please answer this" });
  const askForTrace = () => api(`/agents/${t.agent.id}/wakeup`, "POST", { source: "on_demand", triggerDetail: "manual",
    reason: "rerun_with_provider_trace", payload: { issueId: issue.id }, debug: { providerTrace: "raw" } });
  const messages: string[] = [];
  async function send() {
    for (const [index, kind] of input.split(" ").entries()) {
      if (kind === "trace") await askForTrace();
      else messages.push((await comment()).id);
      // Wait for the receipt, not just the HTTP response, before sending the next message.
      if (busy) await expect.poll(async () => (await server.db.execute(sql`
        select coalesced_count from agent_wakeup_requests
        where agent_id = ${t.agent.id} and status = 'deferred_issue_execution'
      `)).map(r => r.coalesced_count), { timeout: 30_000 }).toEqual([index]);
    }
  }
  if (busy) await duringFirstRun(comment, send);
  else await send();
  const before: Array<[string, string | null]> = busy ? [["succeeded", null]] : [];
  const failed: [string, string] = ["failed", "claude_transient_upstream"];
  await t.states([...before, failed, ["scheduled_retry", null]]);
  await t.settled();
  const [run, retry] = (await t.runs()).slice(before.length);
  if (messages.length) {
    // A retry carries the comments even though its own wake names none of them.
    expect(retry!.context).toMatchObject({ wakeCommentIds: messages });
    for (const id of messages) expect(JSON.stringify(retry!.wake)).not.toContain(id);
  }
  async function setAndRead(on: boolean) {
    await t.setTracing(on);
    const agent = await api(`/agents/${t.agent.id}`);
    expect(agent.runtimeConfig?.debug?.providerTrace === "raw").toBe(on);
  }
  if ((dispatch ?? next) !== initial) await setAndRead(dispatch ?? next);
  const heartbeat = heartbeatService(server.db);
  const { runIds } = await heartbeat.promoteDueScheduledRetries(new Date(retry!.dueAt!.getTime() + 1));
  const own = await t.runs();
  expect(runIds.filter(id => own.some(r => r.id === id))).toEqual([retry!.id]);
  const resume = () => heartbeat.resumeQueuedRuns();
  if (dispatch === undefined) await resume();
  else await switchDuringClaim(issue.id, retry!.id, resume, () => setAndRead(next));
  await t.states([...before, failed, failed, ["scheduled_retry", null]]);
  await t.settled();
  const expected = input.includes("trace") ? ["person", "person"] : [initial ? "setting" : null, next ? "setting" : null];
  expect(await t.tracedBy(JSON.stringify(row), run!.id, retry!.id)).toEqual(expected);
}, 90_000);

it("traces the server's recovery run that carries a person's unanswered message", async () => {
  const t = await setup(CANNOT_START, true);
  const issue = await api(`/companies/${t.companyId}/issues`, "POST", { title: "Answer me", status: "backlog", assigneeAgentId: t.agent.id });
  const setAdapter = (adapterType: string, adapterConfig: Record<string, unknown>, quota = {}) => server.db.update(agents)
    .set({ adapterType, adapterConfig, runtimeConfig: { ...runtimeConfig(true), ...quota } }).where(eq(agents.id, t.agent.id));
  try {
    // The recovery run takes the message over only for a Gemini agent with a quota fallback. A real one needs a paid
    // account, so the agent is one only while the server ends its first run and plans the next, which it holds back.
    const comment = await duringFirstRun(() => api(`/issues/${issue.id}/comments`, "POST", { body: "Please answer this" }), async () => {
      closeProcessRunAdmission();
      await setAdapter("paperclip_runner", { provider: "acpx", acpxAgent: "antigravity" }, { quotaFallbackAgentId: randomUUID() });
    });
    await t.states([["failed", "adapter_failed"], ["queued", null]]);
    await setAdapter("process", { command: t.command });
    const [first, recovery] = await t.runs();
    expect(recovery!.context).toMatchObject({ retryOfRunId: first!.id, retryReason: "issue_continuation_needed", wakeCommentIds: [comment.id] });
    expect(JSON.stringify(recovery!.wake)).not.toContain(comment.id);
    resetProcessRunAdmissionForTests();
    await heartbeatService(server.db).resumeQueuedRuns();
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 30_000 }).toBe("failed");
    await t.settled();
    expect(await t.tracedBy("recovery run with the message, on", first!.id, recovery!.id)).toEqual(["setting", "setting"]);
  } finally {
    resetProcessRunAdmissionForTests();
  }
}, 90_000);

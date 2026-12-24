// test-budget:allow-standalone-db: isolated run-event lock and authenticated server for real process starts
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles } from "@paperclipai/db";
import type { ProviderTraceMetadata } from "@paperclipai/shared";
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

it.each([
  { initial: true, next: true, silent: false },
  { initial: false, next: false, silent: false },
  { initial: true, next: false, silent: false },
  { initial: false, next: true, silent: false },
  { initial: true, next: false, silent: true },
  { initial: false, next: true, silent: true },
])("traces the next run using the agent setting ($initial -> $next, silent=$silent)", async ({ initial, next, silent }) => {
  const companyId = randomUUID();
  await server.db.insert(companies).values({ id: companyId, name: "Recovery", defaultResponsibleUserId: userId,
    issuePrefix: "T" + companyId.slice(0, 6).toUpperCase(), requireBoardApprovalForNewAgents: false });
  await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
    membershipRole: "owner", status: "active" });

  // A missing interpreter fails before provider work (ordinary exit errors need a
  // manual retry). A successful but silent command triggers the missing-comment
  // retry instead. Neither case needs another wake from the test.
  const command = join(server.root, companyId);
  await writeFile(command, silent ? "#!/bin/sh\nexit 0\n" : "#!/missing-interpreter\n", { mode: 0o700 });
  const agent = await api(`/companies/${companyId}/agents`, "POST", {
    name: "Worker", adapterType: "process", adapterConfig: { command },
    runtimeConfig: runtimeConfig(initial),
  });
  const assign = () => api(`/companies/${companyId}/issues`, "POST", {
    title: "Process an input", status: "in_progress", assigneeAgentId: agent.id,
  });
  const runs = () => server.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode,
    context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent.id)).orderBy(heartbeatRuns.createdAt);
  const issue = initial === next ? await assign() : await server.db.transaction(async tx => {
    // Pause the first run's event writer until the board changes the setting.
    await tx.execute(sql`lock table heartbeat_run_events in share mode`);
    const task = await assign();
    await expect.poll(async () => (await tx.execute(sql`
      select 1 from pg_locks where relation = 'heartbeat_run_events'::regclass
        and mode = 'RowExclusiveLock' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))
    `)).length, { timeout: 30_000 }).toBeGreaterThan(0);
    await api(`/agents/${agent.id}`, "PATCH", { runtimeConfig: runtimeConfig(next) });
    return task;
  });
  await expect.poll(async () => (await runs()).map(r => [r.status, r.errorCode]), { timeout: 30_000 })
    .toEqual(silent ? [["succeeded", null], ["succeeded", null]] : [["failed", "adapter_failed"], ["failed", "adapter_failed"]]);
  await expect.poll(async () => (await api("/instance/task-drain")).quiescent, { timeout: 30_000 }).toBe(true);
  const [first, recovered] = await runs();
  const reason = silent ? { retryReason: "missing_issue_comment" } : { source: "issue.continuation_recovery" };
  expect(recovered.context).toMatchObject({ issueId: issue.id, retryOfRunId: first.id, ...reason });
  const traces: ProviderTraceMetadata[] = await api(`/companies/${companyId}/provider-traces?runIds=${first.id},${recovered.id}`);
  console.info("TRACE_PROOF", JSON.stringify({ initial, next, ...reason, first: first.id, recovered: recovered.id,
    traces: traces.map(t => [t.runId, t.id, t.status]) }));
  const requestedBy = `agent:${agent.id}:debug-setting`;
  for (const [run, on] of [[first, initial], [recovered, next]] as const) {
    expect(traces.filter(t => t.runId === run.id)).toMatchObject(on ? [{ companyId, requestedBy }] : []);
    if (on) {
      expect(run.context).toMatchObject({ debug: { providerTrace: "raw" }, providerTraceRequestedBy: requestedBy,
        providerTraceRequestSource: "agent_debug_setting" });
    } else {
      expect(run.context).not.toHaveProperty("debug.providerTrace");
      expect(run.context).not.toHaveProperty("providerTraceRequestedBy");
      expect(run.context).not.toHaveProperty("providerTraceRequestSource");
    }
  }
}, 90_000);

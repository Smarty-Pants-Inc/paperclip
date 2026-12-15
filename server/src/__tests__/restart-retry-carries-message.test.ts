// Fork-only (#26983): the automatic Retry Paperclip requests for a person's message whose run lost its
// runner before acting on it carries that message as the Retry's own wake, so the fresh session answers it.
// Real server, real Postgres, real Retry admission and dispatch, and a real local process agent; nothing mocked.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { beforeAll, describe, it } from "vitest";
import { requestInterruptedNativeTurnRetry } from "../services/heartbeat/restart-interrupted-turn.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_MAINTENANCE_BOOT_TEST_DATABASE_URL");
const databaseSupport = await maintenanceDatabaseSupport(externalDatabaseUrl);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping restart Retry message tests: ${databaseSupport.reason ?? "unsupported environment"}`);
const retryTest = it.extend<{ databaseUrl: string }>({
  databaseUrl: async ({}, use) => {
    const temporary = externalDatabaseUrl ? undefined : await startEmbeddedPostgresTestDatabase("restart-retry-message-");
    const databaseUrl = externalDatabaseUrl ?? temporary!.connectionString;
    try {
      if (externalDatabaseUrl) {
        if (!new URL(databaseUrl).pathname.endsWith("_test")) throw new Error("Restart Retry tests require an owned disposable _test database");
        const fixture = createDb(databaseUrl, { maxConnections: 1 });
        try {
          const tables = await fixture.$client<{ tablename: string }[]>`select tablename from pg_tables where schemaname='public'`;
          if (tables.length) await fixture.$client.unsafe(`truncate ${tables.map(table => `"${table.tablename.replaceAll('"', '""')}"`).join(",")} cascade`);
        } finally { await fixture.$client.end(); }
      }
      await use(databaseUrl);
    } finally { await temporary?.cleanup(); }
  },
});

async function settleClock(server: Awaited<ReturnType<typeof startMaintenanceServer>>) {
  for (let step = 0; step < 60; step++) {
    if (server.proxy.pending === 0 && (await server.snapshot()).idle.active === 0) return server.settled(100);
    if (server.proxy.pending === 0) await server.advance(1_000);
    await delay(50);
  }
  return server.settled();
}

describeDatabase("the automatic Retry after a lost runner", () => {
  beforeAll(async () => {
    await prepareMaintenanceRuntime();
  }, 150_000);

  retryTest("carries the person's unanswered message as its own wake, so the message is not left in history", async ({ databaseUrl, expect }) => {
    const server = await startMaintenanceServer(databaseUrl, { clock: true });
    const fixture = createDb(databaseUrl, { maxConnections: 2 });
    try {
      await settleClock(server);
      const company = await server.api<{ id: string }>("POST", "/companies", { name: "Restart Retry" });
      await fixture.insert(authUsers).values({ id: "local-board", name: "Local operator", email: "restart-retry-local@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
      await fixture.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" }).onConflictDoNothing();
      const [agent] = await fixture.insert(agents).values({ companyId: company.id, name: "Retry process", adapterType: "process", status: "idle", lifecycleState: "ready",
        adapterConfig: { command: process.execPath, args: ["-e", "console.log('restart-retry-proof')"], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      const [task] = await fixture.insert(issues).values({ companyId: company.id, title: "Cold follow-up", status: "in_progress",
        assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();
      // The person's message, and the run it woke: that run lost its runner on the box before any turn (#26983, R40b).
      const [comment] = await fixture.insert(issueComments).values({ companyId: company.id, issueId: task!.id, authorType: "user",
        authorUserId: "local-board", body: "Write file B, hash A and B, and reply with a new token" }).returning();
      const sourceRunId = randomUUID();
      const [wake] = await fixture.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent!.id, source: "on_demand",
        triggerDetail: "manual", reason: "issue_commented", status: "completed", requestedByActorType: "user", requestedByActorId: "local-board",
        runId: sourceRunId, payload: { issueId: task!.id, commentId: comment!.id } }).returning();
      await fixture.insert(heartbeatRuns).values({ id: sourceRunId, companyId: company.id, agentId: agent!.id, issueId: task!.id, nativeIssueId: task!.id,
        runtimeMode: "native", status: "failed", finishedAt: new Date(), responsibleUserId: "local-board", wakeupRequestId: wake!.id,
        errorCode: "native_session_interrupted", error: "runner_remote_process_identity_unavailable",
        contextSnapshot: { issueId: task!.id, wakeReason: "issue_commented", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id] } });
      await settleClock(server);

      const requested = await requestInterruptedNativeTurnRetry(fixture, sourceRunId);
      expect(requested).toMatchObject({ requested: true });
      const requestId = (requested as { requestId: string }).requestId;
      // The Retry's own receipt names the person's message, so its run's wake is that message (dispatch reads the
      // receipt: resumeTaskRetry), and a fresh session's handoff leaves it out of history (session preparation).
      const [receipt] = await fixture.$client`select payload from agent_wakeup_requests where id=${requestId}`;
      expect((receipt!.payload as { taskRetry?: { wakeCommentIds?: string[] } }).taskRetry?.wakeCommentIds).toEqual([comment!.id]);
      // A Retry a person clicks carries no message of its own: only the restart hook names the unanswered one.
      const clicked = await server.api<{ accepted: boolean; requestId: string }>("POST", `/issues/${task!.id}/retry`,
        { observedRunId: sourceRunId, idempotencyKey: randomUUID() });
      const [clickedReceipt] = await fixture.$client`select payload from agent_wakeup_requests where id=${clicked.requestId}`;
      expect((clickedReceipt?.payload as { taskRetry?: { wakeCommentIds?: string[] } } | undefined)?.taskRetry?.wakeCommentIds).toBeUndefined();
    } finally { await server.stop(); await fixture.$client.end(); }
  }, 150_000);
});

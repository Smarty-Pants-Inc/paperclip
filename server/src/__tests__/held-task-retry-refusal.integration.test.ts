// Fork-only: a custody pause still refuses Retry. The policy note, not the free-text reason,
// puts it outside ordinary manual pauses, including on a newly added child.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { beforeAll, describe, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_MAINTENANCE_BOOT_TEST_DATABASE_URL");
const databaseSupport = await maintenanceDatabaseSupport(externalDatabaseUrl);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping held-task Retry tests: ${databaseSupport.reason ?? "unsupported environment"}`);
const heldTest = it.extend<{ databaseUrl: string }>({
  databaseUrl: async ({}, use) => {
    const temporary = externalDatabaseUrl ? undefined : await startEmbeddedPostgresTestDatabase("held-task-retry-");
    const databaseUrl = externalDatabaseUrl ?? temporary!.connectionString;
    try {
      if (externalDatabaseUrl) {
        if (!new URL(databaseUrl).pathname.endsWith("_test")) throw new Error("Held-task Retry tests require an owned disposable _test database");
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

describeDatabase("Retry on a held task", () => {
  beforeAll(async () => {
    await prepareMaintenanceRuntime();
  }, 150_000);

  for (const where of ["task", "parent"] as const) {
    heldTest(`refuses Retry under a subtree hold on the ${where}, names the hold, and runs one Retry after release`, async ({ databaseUrl, expect }) => {
      const server = await startMaintenanceServer(databaseUrl, { clock: true });
      const fixture = createDb(databaseUrl, { maxConnections: 1 });
      try {
        await settleClock(server);
        const company = await server.api<{ id: string }>("POST", "/companies", { name: "Held Retry" });
        await fixture.insert(authUsers).values({ id: "local-board", name: "Local operator", email: "held-retry-local@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
        await fixture.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" }).onConflictDoNothing();
        const [agent] = await fixture.insert(agents).values({ companyId: company.id, name: "Held process", adapterType: "process", status: "idle", lifecycleState: "ready",
          adapterConfig: { command: process.execPath, args: ["-e", "console.log('held-retry-proof')"], cwd: process.cwd() },
          runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
        const [parent] = await fixture.insert(issues).values({ companyId: company.id, title: "Held parent", status: "todo", responsibleUserId: "local-board" }).returning();
        // Under a held parent, the hold is placed before the task exists, so the task is not one of its members.
        const custody = { mode: "pause", reason: "Custody hold for the review",
          releasePolicy: { strategy: "manual", note: "custody" } };
        const parentHold = where === "parent"
          ? await server.api<{ hold: { id: string } }>("POST", `/issues/${parent!.id}/tree-holds`, custody)
          : null;
        const [task] = await fixture.insert(issues).values({ companyId: company.id, title: "Held task", status: "todo", parentId: parent!.id,
          assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();
        const [source] = await fixture.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent!.id, issueId: task!.id, status: "failed", finishedAt: new Date(), responsibleUserId: "local-board", errorCode: "process_failed",
          contextSnapshot: { issueId: task!.id }, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
        const taskHold = parentHold
          ?? await server.api<{ hold: { id: string } }>("POST", `/issues/${task!.id}/tree-holds`, custody);
        const holdRoot = where === "task" ? task! : parent!;
        await settleClock(server);

        const refused = await server.api("POST", `/issues/${task!.id}/retry`, { observedRunId: source!.id, idempotencyKey: randomUUID() })
          .then(() => null, (error: Error) => error.message);
        expect(refused).toContain(": 409 ");
        expect(refused).toContain("\"code\":\"task_retry_held\"");
        // A parent's hold is named only generically: its reason and placer belong to that task.
        if (where === "task") expect(refused).toContain("Custody hold for the review");
        else { expect(refused).toContain("under a hold on a parent task"); expect(refused).not.toContain("Custody hold for the review"); }
        expect(refused).toContain(`"holdId":"${taskHold.hold.id}"`);
        expect(refused).toContain(`"rootIssueId":"${holdRoot.id}"`);
        const [parked] = await fixture.$client`select count(*)::integer as count from agent_wakeup_requests where company_id=${company.id} and reason='task_retry'`;
        expect(parked!.count).toBe(0);
        const view = await server.api<{ interruption: { canRetry: boolean; retryRefusal?: { code: string; message: string } } | null }>("GET", `/issues/${task!.id}`);
        expect(view.interruption).toMatchObject({ canRetry: false, retryRefusal: { code: "task_retry_held" } });
        expect(view.interruption!.retryRefusal!.message).toContain(where === "task" ? "Custody hold for the review" : "under a hold on a parent task");
        if (where === "parent") expect(JSON.stringify(view)).not.toContain("Custody hold for the review");

        await server.api("POST", `/issues/${holdRoot.id}/tree-holds/${taskHold.hold.id}/release`, { reason: "Review done", metadata: { wakeAgents: false } });
        const retry = await server.api<{ accepted: boolean; requestId: string }>("POST", `/issues/${task!.id}/retry`, { observedRunId: source!.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await server.realtime();
        let executed: Record<string, unknown> | undefined;
        for (let step = 0; step < 300; step++) {
          await delay(100);
          [executed] = await fixture.$client`select status, stdout_excerpt from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
          if (executed?.status === "succeeded") break;
        }
        await server.freeze();
        expect(executed, JSON.stringify(executed)).toMatchObject({ status: "succeeded", stdout_excerpt: expect.stringContaining("held-retry-proof") });
        const [count] = await fixture.$client`select count(*)::integer as count from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
        expect(count!.count).toBe(1);
      } finally { await server.stop(); await fixture.$client.end(); }
    }, 150_000);
  }
});

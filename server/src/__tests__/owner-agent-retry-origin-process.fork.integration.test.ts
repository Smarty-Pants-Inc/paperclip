// Fork-only positive control for "no Retry makes origin A", on a real server process with a real local process agent:
// P writes in his chat, P stops the live turn, P writes again. The run the server starts for his new message must carry
// no retry link, have no Retry's wake bound to it, and start from the chat outbox's own wake for that message,
// requested by him. Real server, real Postgres, real HTTP routes; nothing mocked. The records are read back.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { and, desc, eq, sql } from "drizzle-orm";
import { beforeAll, describe, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const databaseSupport = await maintenanceDatabaseSupport(undefined);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping the origin control: ${databaseSupport.reason ?? "unsupported environment"}`);

describeDatabase("his new message after a stopped turn starts a run of its own (real process)", () => {
  beforeAll(async () => { await prepareMaintenanceRuntime(); }, 150_000);

  it("S-A: no retry link, no Retry's wake, initiating wake is the outbox's for his message", async ({ expect }) => {
    const temporary = await startEmbeddedPostgresTestDatabase("owner-agent-retry-origin-");
    const server = await startMaintenanceServer(temporary.connectionString);
    const db = createDb(temporary.connectionString, { maxConnections: 1 });
    try {
      const P = "local-board";
      const company = await server.api<{ id: string }>("POST", "/companies", { name: "Origin control" });
      await db.insert(authUsers).values({ id: P, name: "Local operator", email: "origin-control@example.test", createdAt: new Date(), updatedAt: new Date() })
        .onConflictDoNothing();
      await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: P, status: "active", membershipRole: "owner" })
        .onConflictDoNothing();
      const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Pat's agent", adapterType: "process", status: "idle",
        lifecycleState: "ready", adapterConfig: { command: process.execPath, args: ["-e", "setTimeout(() => console.log('turn done'), 20000)"], cwd: process.cwd() }, // test-budget:allow-sleep: the agent's own process
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      const [chat] = await db.insert(issues).values({ companyId: company.id, title: "Pat and Pat's agent", status: "in_progress",
        assigneeAgentId: agent!.id, conversationAgentId: agent!.id, conversationUserId: P, conversationState: "active", createdByUserId: P }).returning();
      const runOf = async (excluding: string[]) => {
        for (let step = 0; step < 300; step++) {
          const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, company.id), eq(heartbeatRuns.agentId, agent!.id),
            excluding.length ? sql`${heartbeatRuns.id} not in (${sql.join(excluding.map(id => sql`${id}::uuid`), sql`, `)})` : undefined))
            .orderBy(desc(heartbeatRuns.createdAt)).limit(1);
          if (run) return run;
          await delay(100);
        }
        return null;
      };
      const first = await server.api<{ id: string }>("POST", `/issues/${chat!.id}/comments`, { body: "Start the draft.", clientRequestId: `chat-${randomUUID()}` });
      const turn = await runOf([]);
      expect(turn, "his first message started a turn").not.toBeNull();
      for (let step = 0; step < 300; step++) {
        const [row] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turn!.id));
        if (row?.status === "running") break;
        await delay(100);
      }
      await server.api("POST", `/heartbeat-runs/${turn!.id}/cancel`, {});
      for (let step = 0; step < 300; step++) {
        const [row] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turn!.id));
        if (row && !["running", "queued"].includes(row.status)) break;
        await delay(100);
      }
      const second = await server.api<{ id: string }>("POST", `/issues/${chat!.id}/comments`, { body: "Carry on from where you stopped.", clientRequestId: `chat-${randomUUID()}` });
      const run = await runOf([turn!.id]);
      const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, company.id), eq(agentWakeupRequests.agentId, agent!.id)));
      const [stopped] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turn!.id));
      const summary = { firstComment: first.id, secondComment: second.id, stopped: stopped?.status,
        run: run ? { id: run.id, status: run.status, retryOfRunId: run.retryOfRunId, wakeupRequestId: run.wakeupRequestId,
          context: Object.keys(run.contextSnapshot ?? {}).sort(),
          continuation: Object.keys(((run.contextSnapshot ?? {}) as Record<string, unknown>).explicitUserContinuation as object ?? {}).sort() } : null,
        wakes: wakes.map(wake => ({ id: wake.id, key: wake.idempotencyKey, reason: wake.reason, status: wake.status, runId: wake.runId,
          requestedBy: wake.requestedByActorType, taskRetry: Boolean((wake.payload as Record<string, unknown> | null)?.taskRetry),
          executionWait: (wake.payload as Record<string, unknown> | null)?.executionWait ?? null })) };
      console.log(`S-A control (process): ${JSON.stringify(summary)}`);
      expect(run, JSON.stringify(summary)).not.toBeNull();
      expect(run!.retryOfRunId).toBeNull();
      expect(wakes.filter(wake => wake.runId === run!.id && (wake.reason === "task_retry" || wake.reason === "retry_failed_run"
        || Boolean((wake.payload as Record<string, unknown> | null)?.taskRetry)))).toEqual([]);
      expect(wakes.find(wake => wake.id === run!.wakeupRequestId), JSON.stringify(summary)).toMatchObject({
        idempotencyKey: `conversation-comment:${second.id}`, requestedByActorType: "user", requestedByActorId: P, runId: run!.id });
    } finally { await server.stop(); await db.$client.end(); await temporary.cleanup(); }
  }, 150_000);
});

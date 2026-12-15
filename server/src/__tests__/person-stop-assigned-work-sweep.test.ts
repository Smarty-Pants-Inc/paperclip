import { randomUUID } from "node:crypto";
import { and, eq, sql as sqlTag } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agents, agentTaskSessions, agentWakeupRequests, approvals, companies, createDb, heartbeatRuns, issueApprovals,
  issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations,
} from "@paperclipai/db";
import { recoveryService } from "../services/recovery/service.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
if (!recoveryPostgresSupport.supported) console.warn(`Skipping person-stop sweep tests: ${recoveryPostgresSupport.reason}`);

const HOUR = 60 * 60_000;

/**
 * The assigned-work invariant on real rows. Each stranded shape below was
 * measured on staging on 2026-11-12; the existing stranded sweep leaves each
 * of them with nothing pending, and the invariant sweep gives each exactly one
 * ordinary continuation wake.
 */
describePostgres("a person's Stop and the assigned-work sweep", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("person-stop-sweep-");
    db = createDb(temporary.connectionString);
  }, 240_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  /** A wake queue stand-in that records each wake as a durable pending row. */
  function wakeQueue() {
    const calls: Array<{ agentId: string; issueId: string; source: unknown }> = [];
    const enqueueWakeup = vi.fn(async (agentId: string, opts?: { payload?: Record<string, unknown> | null; contextSnapshot?: Record<string, unknown>; reason?: string | null }) => {
      const issueId = String(opts?.payload?.issueId);
      const [issue] = await db.select({ companyId: issues.companyId }).from(issues).where(eq(issues.id, issueId));
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId: issue.companyId, agentId, source: "automation",
        triggerDetail: "system", reason: opts?.reason ?? null, payload: opts?.payload ?? null, status: "queued" }).returning();
      calls.push({ agentId, issueId, source: opts?.contextSnapshot?.source });
      return { id: wake.id } as never;
    });
    return { calls, enqueueWakeup };
  }

  async function seedCompany() {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Invariant fixture", issuePrefix: `I${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "codex_local", status: "idle", adapterConfig: {} });
    let number = 0;
    async function issue(values: Partial<typeof issues.$inferInsert> = {}) {
      const id = randomUUID();
      number += 1;
      await db.insert(issues).values({ id, companyId, title: `Task ${number}`, status: "in_progress", assigneeAgentId: agentId,
        issueNumber: number, identifier: `I${companyId.slice(0, 7)}-${number}`, updatedAt: new Date(Date.now() - 3 * HOUR),
        createdAt: new Date(Date.now() - 5 * HOUR), ...values });
      return id;
    }
    async function run(issueId: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
      const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "interrupted",
        errorCode: "server_shutdown_interrupted", startedAt: new Date(Date.now() - 4 * HOUR), finishedAt: new Date(Date.now() - 3 * HOUR),
        livenessState: "needs_followup", contextSnapshot: { issueId, taskId: issueId }, createdAt: new Date(Date.now() - 4 * HOUR),
        ...values }).returning();
      return row;
    }
    return { companyId, agentId, issue, run };
  }

  it.each([
    ["a turn-only Stop whose run then failed", { personStop: { requestedAt: new Date().toISOString() } }],
    ["a person's cancel of the run", { cancelledByActorType: "user", cancelledByUserId: "operator" }],
    ["a Stop of the run before its turn started (the person's own request)", { startupCancellation: { requestedAt: new Date().toISOString(), requestedBy: { type: "board", userId: "operator" } } }],
  ])("a person's Stop is not undone by the sweep: %s", async (_name, resultJson) => {
    const f = await seedCompany();
    const issueId = await f.issue();
    await f.run(issueId, { status: "failed", errorCode: "native_restart_recovery_blocked", resultJson });
    const queue = wakeQueue();
    const recovery = recoveryService(db, { enqueueWakeup: queue.enqueueWakeup, scheduleRecoveryRetry: async () => null });
    expect(await recovery.assignedWork.checkIssue({ companyId: f.companyId, issueId }))
      .toMatchObject({ outcome: "ok", verdict: { clause: "waiting", reason: "user_stop" } });
    expect(queue.calls).toHaveLength(0);
  }, 60_000);

  it("the same stranded task, with nobody having stopped it, is still continued once", async () => {
    const f = await seedCompany();
    const issueId = await f.issue();
    await f.run(issueId, { status: "failed", errorCode: "native_restart_recovery_blocked" });
    const queue = wakeQueue();
    const recovery = recoveryService(db, { enqueueWakeup: queue.enqueueWakeup, scheduleRecoveryRetry: async () => null });
    expect(await recovery.assignedWork.checkIssue({ companyId: f.companyId, issueId })).toMatchObject({ outcome: "repaired" });
    expect(queue.calls).toHaveLength(1);
  }, 60_000);

  it("a system startup cancellation is not a person's Stop: the stranded task is still continued", async () => {
    const f = await seedCompany();
    const issueId = await f.issue();
    await f.run(issueId, { status: "failed", errorCode: "native_restart_recovery_blocked",
      resultJson: { startupCancellation: { requestedAt: new Date().toISOString() } } });
    const queue = wakeQueue();
    const recovery = recoveryService(db, { enqueueWakeup: queue.enqueueWakeup, scheduleRecoveryRetry: async () => null });
    expect(await recovery.assignedWork.checkIssue({ companyId: f.companyId, issueId })).toMatchObject({ outcome: "repaired" });
    expect(queue.calls).toHaveLength(1);
  }, 60_000);
});

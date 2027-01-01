import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, controllerInstances, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// Several servers share one database. A wake for a task arrives on this one while the task's run belongs to another. The real
// admission decides on real rows: a second run would end the first one's resume as superseded, and leave its conversation.
describeEmbeddedPostgres("a wake for a task whose run is live on another server", () => {
  const fixture = nativeRestartFixture();
  const soon = () => new Date(Date.now() + 60_000), past = () => new Date(Date.now() - 1_000);
  type Row = { finalization?: Partial<typeof nativeRunFinalizations.$inferInsert>; preparedBy?: "live" | "stopped"; second: boolean };
  const cases: Record<string, () => Row> = {
    "it runs there": () => ({ finalization: { controllerBootId: randomUUID(), leaseOwner: "there", leaseExpiresAt: soon() }, second: false }),
    "it is being prepared there": () => ({ preparedBy: "live", second: false }),
    "it waits there for its own resume": () => ({ finalization: { controllerBootId: randomUUID(), phase: "retryable_failure", nextAttemptAt: soon(),
      failureCode: "native_controller_recovery_waiting_for_owner" }, second: false }),
    "its server is gone and the lease is over": () => ({ finalization: { controllerBootId: randomUUID(), leaseOwner: "there", leaseExpiresAt: past() }, second: true }),
    "the server that prepared it has stopped": () => ({ preparedBy: "stopped", second: true }),
    "it was this server's, which lost it": () => ({ finalization: { controllerBootId: currentControllerBootId(), leaseOwner: "here", leaseExpiresAt: soon() }, second: true }),
  };

  async function runElsewhere(row: Row) {
    const { companyId, agentId } = fixture.current;
    const { db, runId, issueId } = await fixture.seedRun(randomUUID());
    const boot = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    if (row.preparedBy) await db.insert(controllerInstances).values({ bootId: boot, processSpace: "there", pid: 4242, leaseExpiresAt: soon(),
      ...(row.preparedBy === "stopped" ? { stoppedAt: past() } : {}) });
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, nativePhaseUpdatedAt: new Date(), contextSnapshot: { issueId },
      controllerProcess: row.preparedBy ? { bootId: boot } : null }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ phase: "observed", controllerBootId: null, leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: null,
      ...row.finalization }).where(eq(nativeRunFinalizations.runId, runId));
    await db.update(issues).set({ status: "in_progress", assigneeAgentId: agentId, executionRunId: runId, responsibleUserId: userId }).where(eq(issues.id, issueId));
    const others = () => db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    return { companyId, agentId, db, runId, issueId, userId, others, wakes };
  }

  it.each(Object.keys(cases))("a scheduled check of the task's own: %s", async name => {
    const row = cases[name]!();
    const run = await runElsewhere(row);
    const heartbeat = heartbeatService(run.db);
    try {
      await heartbeat.wakeup(run.agentId, { source: "automation", triggerDetail: "system", reason: "issue_monitor_due", payload: { issueId: run.issueId },
        contextSnapshot: { issueId: run.issueId, wakeReason: "issue_monitor_due", source: "issue.monitor" }, requestedByActorType: "system" });
      expect(await run.others()).toHaveLength(row.second ? 1 : 0);
      // Not lost: joined to the live run, or saved behind the one that waits.
      if (!row.second) expect((await run.wakes()).map(wake => wake.status)).toEqual([name.includes("resume") ? "deferred_issue_execution" : "coalesced"]);
      const [first] = await run.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
      if (!row.second) expect(first!.status).toBe("running");
    } finally { await heartbeat.drainActiveRunExecutions(); }
  });

  it("a person's comment is saved behind the run, once", async () => {
    const run = await runElsewhere(cases["it runs there"]!());
    const [comment] = await run.db.insert(issueComments).values({ companyId: run.companyId, issueId: run.issueId, body: "One thing more.", authorUserId: run.userId }).returning();
    const heartbeat = heartbeatService(run.db);
    try {
      await heartbeat.wakeup(run.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId: run.issueId, commentId: comment!.id },
        contextSnapshot: { issueId: run.issueId, wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: comment!.id, commentId: comment!.id },
        requestedByActorType: "user", requestedByActorId: run.userId });
      expect(await run.others()).toHaveLength(0);
      expect((await run.wakes()).map(wake => wake.status)).toEqual(["deferred_issue_execution"]);
    } finally { await heartbeat.drainActiveRunExecutions(); }
  });
});

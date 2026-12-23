// Fork: a run ended with an error and a person writes a message. The server's pass over stranded tasks looks at the task just
// then: the message has set it to "todo" and its run isn't there yet. It booked a retry of the failed run beside the message's
// own run, so the agent started twice for one message. Real pass, scheduler and PostgreSQL; the runs are written in.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { heartbeatService } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the pass over stranded tasks and a message's own run", () => {
  const PERSON = "stranded-person";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stranded-newer-run-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@stranded.example.invalid", createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function failedTask(prefix: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), at = new Date(Date.now() - 5_000);
    await db.insert(companies).values({ id: companyId, name: "Stranded", issuePrefix: prefix, requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: "/usr/bin/false" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep going", status: "todo", assigneeAgentId: agentId, createdByUserId: PERSON, responsibleUserId: PERSON, originKind: "manual" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, scopeKind: "issue", issueId, invocationSource: "on_demand", triggerDetail: "manual",
      responsibleUserId: PERSON, status: "failed", errorCode: "adapter_failed", error: "Process exited with code 1", exitCode: 1, resultJson: { failureCause: "exit_code_1" },
      createdAt: at, startedAt: at, finishedAt: new Date(at.getTime() + 500), contextSnapshot: { issueId, taskId: issueId } });
    return { companyId, agentId, issueId, runId };
  }
  const retriesOf = (runId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));

  it("books no retry when the message's run begins while the pass waits for the task", async () => {
    const task = await failedTask("SNR");
    let pass!: Promise<unknown>;
    await db.transaction(async tx => {
      await tx.execute(sql`select id from issues where id = ${task.issueId} for update`);
      pass = heartbeatService(db).reconcileStrandedAssignedIssues({ companyId: task.companyId, issueId: task.issueId });
      // The pass has decided and waits for the task's lock, which the message holds.
      await expect.poll(async () => Number((await db.execute(sql`select count(*)::int as waiting from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock'`) as unknown as Array<{ waiting: number }>)[0]!.waiting), { timeout: 20_000 }).toBeGreaterThan(0);
      await tx.insert(heartbeatRuns).values({ companyId: task.companyId, agentId: task.agentId, scopeKind: "issue", issueId: task.issueId, invocationSource: "automation",
        triggerDetail: "system", responsibleUserId: PERSON, status: "running", startedAt: new Date(), contextSnapshot: { issueId: task.issueId, taskId: task.issueId, wakeReason: "issue_commented" } });
    });
    await pass;
    expect(await retriesOf(task.runId)).toEqual([]);
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.issueId, task.issueId)))).toHaveLength(2);
  }, 60_000);

  it("still books the retry when no other run has begun", async () => {
    const task = await failedTask("SNS");
    await heartbeatService(db).reconcileStrandedAssignedIssues({ companyId: task.companyId, issueId: task.issueId });
    expect(await retriesOf(task.runId)).toMatchObject([{ status: "scheduled_retry", scheduledRetryReason: "transient_failure" }]);
  }, 60_000);

  it("takes a message that comes after the pass into the booked retry", async () => {
    const task = await failedTask("SNP"), heartbeat = heartbeatService(db);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: task.companyId, issueId: task.issueId });
    const [comment] = await db.insert(issueComments).values({ companyId: task.companyId, issueId: task.issueId, authorType: "user", authorUserId: PERSON, body: "Please try once more." }).returning();
    closeProcessRunAdmission();
    try {
      await heartbeat.wakeup(task.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: PERSON,
        payload: { issueId: task.issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: task.issueId, taskId: task.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    } finally { resetProcessRunAdmissionForTests(); }
    const [retry, ...more] = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, task.companyId))).filter(run => run.id !== task.runId);
    expect(more, "one start").toEqual([]);
    expect(retry).toMatchObject({ status: "scheduled_retry", retryOfRunId: task.runId, contextSnapshot: { wakeCommentId: comment!.id, wakeReason: "issue_commented" } });
  }, 60_000);
});

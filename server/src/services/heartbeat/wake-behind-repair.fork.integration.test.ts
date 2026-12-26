// Fork: the server queues a repair run for a task that its agent left open. A message or a finished subtask can come after that
// run was claimed and before it is handed to the agent. It waits behind the repair, and because it waits, the server cancels
// the repair, which did no work. What waited must start then.
// Real PostgreSQL, the server's own heartbeat service and sweep, and real processes as the agents.
import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a wake behind the server's own repair run", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("paperclip-wake-behind-repair-"); db = createDb(database.connectionString); }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await database?.cleanup(); }, 60_000);

  it.each(["a person's message", "a finished subtask", "a wake for another agent"])("starts when the repair is taken back before it began: %s", async what => {
    const companyId = randomUUID(), owner = randomUUID(), other = randomUUID(), agentId = randomUUID(), secondId = randomUUID(), issueId = randomUUID(), now = Date.now();
    await db.insert(authUsers).values([owner, other].map(id => ({ id, name: "A member", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `R${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`, defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values([owner, other].map(principalId => ({ companyId, principalType: "user" as const, principalId, membershipRole: "operator", status: "active" })));
    await db.insert(agents).values([agentId, secondId].map(id => ({ id, companyId, name: id === agentId ? "Worker" : "Second worker", role: "engineer", status: "active", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], cwd: "/tmp" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } })));
    await db.insert(issues).values({ id: issueId, companyId, title: "A task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    // The agent's run ended well and left the task open; another run takes the agent's only slot.
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", status: "succeeded", livenessState: "advanced", responsibleUserId: owner, runtimeMode: "legacy",
      invocationSource: "assignment", triggerDetail: "system", createdAt: new Date(now - 61_000), startedAt: new Date(now - 60_000), finishedAt: new Date(now - 30_000),
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned" } });
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date(), contextSnapshot: {} }).returning();
    const heartbeat = heartbeatService(db);
    const runs = (agent: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agent))).orderBy(asc(heartbeatRuns.createdAt));
    const repairs = async () => (await runs(agentId)).filter(run => run.contextSnapshot?.wakeReason === "issue_disposition_repair");
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    expect((await repairs()).map(run => run.status), "the repair waits for the slot").toEqual(["queued"]);
    // The slot is free. The wake comes as soon as the repair is claimed, while the server still prepares it.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    const pass = heartbeat.resumeQueuedRuns();
    for (const end = Date.now() + 30_000; (await repairs())[0]!.status === "queued" && Date.now() < end;) await new Promise(done => setTimeout(done, 5));
    const to = what.includes("another agent") ? secondId : agentId;
    if (what.includes("message")) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: other, body: "Check April." }).returning();
      await heartbeat.wakeup(to, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: other,
        payload: { issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, wakeReason: "issue_commented", source: "issue.comment" } });
    } else {
      await heartbeat.wakeup(to, { source: "automation", triggerDetail: "system", reason: "issue_children_completed", requestedByActorType: "system", requestedByActorId: null,
        payload: { issueId, completedChildIssueId: randomUUID() }, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_children_completed", source: "issue.children_completed",
          // What the subtask's own accepted ending sends: new input, which never joins a run at work.
          statusDecisionSource: "native_status_decision", nativeChildCompletionDecisionId: randomUUID() } });
    }
    await pass;
    await heartbeat.drainActiveRunExecutions();
    expect((await repairs())[0], "they met").toMatchObject({ status: "cancelled", errorCode: "legacy_disposition_repair_suppressed", processStartedAt: null });
    const waiting = () => db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return waiting(); }, { timeout: 15_000, message: "nothing waits any more" }).toEqual([]);
    const reason = what.includes("message") ? "issue_commented" : "issue_children_completed";
    // The task belongs to the first agent, so the server turns the other agent's run away, as it does without a repair.
    expect((await runs(to)).filter(run => run.contextSnapshot?.wakeReason === reason).map(run => run.status)).toEqual([to === agentId ? "succeeded" : "cancelled"]);
  }, 90_000);
});

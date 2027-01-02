// Fork: a person's message that was saved during a Stop waits behind two gates that open one after the other: the stopped run ends, and seconds
// later the agent is ready. Each of them names the message. It has to start with the second one, not 30 seconds after the first.
// Real PostgreSQL, queue and workers.
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, heartbeatRuns, issueComments } from "@paperclipai/db";
import { notifyDeferredWakesForIssue } from "../services/deferred-execution-notifications.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { setupDeferredReceiptSuite, waitForReal } from "./helpers/deferred-execution-receipt-harness.js";

describe("a message saved during a pause", () => {
  const ctx = setupDeferredReceiptSuite();
  // Only the hand-over to the queue is asked here, not the turn.
  beforeAll(() => closeProcessRunAdmission());
  afterAll(() => resetProcessRunAdmissionForTests());

  it("starts when its second gate opens, seconds after the first", async () => {
    const { companyId, agent, issue, source, actorId } = await ctx.fixture(), { db, heartbeat } = ctx;
    await db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null, resultJson: null }).where(eq(heartbeatRuns.id, source.id));
    const gateOpens = () => db.transaction(tx => notifyDeferredWakesForIssue(tx, { companyId, issueId: issue.id }));
    const agentIs = (status: "paused" | "idle") => db.update(agents).set({ status }).where(eq(agents.id, agent.id));
    await agentIs("paused");
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user", authorUserId: actorId, body: "Blue paper, please." }).returning();
    await expect(heartbeat.wakeup(agent.id, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: actorId, payload: { issueId: issue.id, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: issue.id, taskId: issue.id, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } })).rejects.toThrow();
    const saved = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agent.id))))[0]!;
    expect(await saved()).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { executionWait: { trigger: "pause_lifted" } } });
    const starts = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, source.id)));

    await heartbeat.registerDeferredReceiptWork(ctx.coordinator, () => true).ready;
    // The query that looks for messages whose pause was lifted names the agent so.
    const tries = () => ctx.statements.filter(query => query.includes("pause_agent")).length;
    const before = tries();
    await gateOpens();
    await waitForReal(() => expect(tries(), "the first gate had its try").toBeGreaterThan(before), { timeout: 10_000 });
    await Promise.allSettled([...ctx.passes]);
    expect(await starts(), "the agent is still paused").toEqual([]);

    await agentIs("idle");
    await gateOpens();
    await waitForReal(async () => expect(await starts()).toHaveLength(1), { timeout: 10_000 });
    expect((await saved()).runId).toBe((await starts())[0]!.id);
  }, 60_000);
});

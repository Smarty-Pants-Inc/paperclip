import { randomUUID } from "node:crypto";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { callbacks, runControlPostgresSupport, setupRunControlDatabase } from "./__tests__/run-control-fixtures.js";
import { savedInputFollowsStops } from "../saved-receipt-authority.js";
import { createHeartbeatRunControl } from "./run-control.js";

vi.mock("../live-events.js", () => ({ publishLiveEvent: vi.fn() }));
vi.mock("../local-service-supervisor.js", async original => ({ ...await original<typeof import("../local-service-supervisor.js")>(), terminateLocalService: vi.fn() }));

// Two people work on a task. A Stop holds back the words of the person who pressed it, and nobody else's: the other one's message would lie for ever.
describe.skipIf(!runControlPostgresSupport.supported)("Anna's message on a run that was stopped", () => {
  let db: Db;
  const { fixture } = setupRunControlDatabase("own-stop-holds-message-", value => { db = value; });

  type Press = readonly [who: "Anna" | "Ben", secondsBeforeTheEnd: number];
  it.each([
    [[["Ben", 5]], true], [[["Anna", 20], ["Ben", 5]], true], [[["Ben", 20]], true],
    [[["Anna", 5]], false], [[["Ben", 20], ["Anna", 5]], false], [[["Anna", 20], ["Ben", 7], ["Anna", 5]], false],
  ] as [Press[], boolean][])("written 10 seconds before the end, presses %j: it starts by itself: %s", async (presses, starts) => {
    const { company, agent } = await fixture(), end = Date.now(), at = (seconds: number) => new Date(end - seconds * 1_000);
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Check March", status: "in_progress", assigneeAgentId: agent.id }).returning();
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company.id, agentId: agent.id, nativeIssueId: issue.id, runtimeMode: "native",
      status: "cancelled", finishedAt: at(0), processPid: 2_000_000_000, resultJson: { cancelledByActorType: "user", cancelledByUserId: presses[0]![0],
        cancellation: { reason: "Cancelled by a user", source: "operator", expected: true, initiator: { type: "user", id: presses[0]![0] }, recordedAt: at(presses[0]![1]).toISOString() },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId: company.id, issueId: issue.id, scope: "run",
          reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() },
        personStop: { requestedAt: at(presses[0]![1]).toISOString(), userId: presses[0]![0] }, personStopAttempts: [],
        personStopPresses: presses.map(([userId, seconds]) => ({ pressId: randomUUID(), requestId: null, userId, pressedAt: at(seconds).toISOString(), target: "finalization", attemptId: null })) } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: company.id, issueId: issue.id, phase: "terminal_failure", failureCode: "native_retry_cancelled" });
    const [comment] = await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorType: "user", authorUserId: "Anna",
      body: "Look at April too.", createdAt: at(10) }).returning();
    await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand", reason: "issue_execution_deferred",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "Anna",
      payload: withQueuedCommentIdsInWakePayload({ issueId: issue.id, commentId: comment.id, _paperclipWakeContext: { issueId: issue.id,
        wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] } }, [comment.id]) });
    const deps = callbacks(db), control = createHeartbeatRunControl(db, deps);
    const [whole] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    for (const row of [whole!, (await deps.getRunExecutionWait(company.id, runId))!]) {
      vi.mocked(deps.enqueueWakeup).mockClear();
      await control.resumeRemoteStopComments(row);
      expect(deps.enqueueWakeup).toHaveBeenCalledTimes(starts ? 1 : 0);
    }
    // The same where the task's admission looks at every Stop since the message.
    expect(await savedInputFollowsStops(db, { companyId: company.id, id: issue.id }, agent.id, at(10), null, "Anna")).toBe(starts);
  });

  // Input of several people goes as a whole, so the stopper's own older words would go along.
  it.each([["before the end by 12", false], ["before the end by 2", true]] as const)("one request with Ben's words, written %s seconds, and then Anna's: after Ben's Stop 5 seconds before the end it starts: %s", async (when, starts) => {
    const { company, agent } = await fixture(), end = Date.now(), at = (seconds: number) => new Date(end - seconds * 1_000);
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Check March", status: "in_progress", assigneeAgentId: agent.id }).returning();
    const runId = randomUUID(), said = starts ? 2 : 12;
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company.id, agentId: agent.id, nativeIssueId: issue.id, runtimeMode: "native",
      status: "cancelled", finishedAt: at(0), processPid: 2_000_000_000, resultJson: { cancelledByActorType: "user", cancelledByUserId: "Ben",
        cancellation: { reason: "Cancelled by a user", source: "operator", expected: true, initiator: { type: "user", id: "Ben" }, recordedAt: at(5).toISOString() },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId: company.id, issueId: issue.id, scope: "run",
          reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() },
        personStop: { requestedAt: at(5).toISOString(), userId: "Ben" }, personStopAttempts: [],
        personStopPresses: [{ pressId: randomUUID(), requestId: null, userId: "Ben", pressedAt: at(5).toISOString(), target: "finalization", attemptId: null }] } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: company.id, issueId: issue.id, phase: "terminal_failure", failureCode: "native_retry_cancelled" });
    const say = async (authorUserId: string, seconds: number) => (await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorType: "user", authorUserId,
      body: `${authorUserId} says`, createdAt: at(seconds) }).returning())[0]!.id;
    const ids = [await say("Ben", said), await say("Anna", starts ? 1 : 10)];
    await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand", reason: "issue_execution_deferred",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "Ben",
      payload: withQueuedCommentIdsInWakePayload({ issueId: issue.id, commentId: ids[1], _paperclipWakeContext: { issueId: issue.id,
        wakeReason: "issue_commented", wakeCommentId: ids[1], wakeCommentIds: ids } }, ids) });
    const deps = callbacks(db), control = createHeartbeatRunControl(db, deps);
    const [whole] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await control.resumeRemoteStopComments(whole!);
    expect(deps.enqueueWakeup).toHaveBeenCalledTimes(starts ? 1 : 0);
    expect(await savedInputFollowsStops(db, { companyId: company.id, id: issue.id }, agent.id, at(starts ? 1 : 10), null, "Anna", ids)).toBe(starts);
  });
});

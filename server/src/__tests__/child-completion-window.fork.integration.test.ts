import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import {
  agents, agentWakeupRequests, authUsers, heartbeatRuns, issueRelations, issues,
  nativeRunFinalizations, nativeRunResults, statusDecisionEffects, workAssessments,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildNativeContinuationPrompt } from "../services/native-runtime/native-continuation.js";
import { ensureNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { arbitrateNativeStatus } from "../services/native-runtime/status-arbiter.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("direct child completion wakes", () => {
  const pg = useEmbeddedPostgres("child-completion-window-");

  async function family(size: number, open: number[]) {
    const { db } = pg;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Reports");
    const app = routeApp(db, actor, issueRoutes);
    const agentId = randomUUID(), parentId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reporter", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "console.log('received')"] },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } });
    const issue = { title: "Gather results", description: null };
    await db.insert(issues).values({ ...issue, id: parentId, companyId, status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const children = Array.from({ length: size }, (_, index) => {
      const n = index + 1;
      const time = new Date(Date.UTC(2025, 0, n));
      return { id: randomUUID(), companyId, parentId, issueNumber: n, identifier: `T${companyId.slice(0, 6).toUpperCase()}-${n}`, title: `Part ${n}`,
        status: open.includes(n) ? "todo" : "done", completedAt: open.includes(n) ? null : time, updatedAt: time };
    });
    await db.insert(issues).values(children);
    const finish = async (n: number, status = "done") => {
      const response = await request(app).patch(`/api/issues/${children[n - 1]!.id}`).send({ status, comment: `Report ${n}` });
      expect(response.status, response.body.error).toBe(200);
    };
    const receive = async (last: () => Promise<unknown>) => {
      let unsubscribe: () => void;
      const queued = new Promise<void>(resolve => {
        unsubscribe = subscribeCompanyLiveEvents(companyId, event => {
          if (event.type === "heartbeat.run.queued" && event.payload.agentId === agentId) resolve();
        });
      });
      try {
        await last();
        await queued;
        await heartbeatService(db).drainActiveRunExecutions();
      } finally {
        unsubscribe!();
      }
      const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
      const contextSnapshot = runs.find(r => r.contextSnapshot?.wakeReason === "issue_children_completed")?.contextSnapshot;
      if (!contextSnapshot) throw new Error("Missing child completion wake");
      expect(contextSnapshot.childIssueIds).toEqual(children.map(c => c.id));
      const wake = await buildPaperclipWakePayload({ db, companyId, contextSnapshot });
      if (!wake) throw new Error("Missing wake payload");
      const previousRunId = randomUUID();
      const resume = (payload: object) => buildNativeContinuationPrompt({ issue, previousIssue: issue, previousRunId,
        wakePayload: { ...payload, executionContinuation: { version: 1, resumeDelta: { baseRunId: previousRunId, messages: [] } } } });
      return { contextSnapshot, wake, prompt: renderPaperclipWakePrompt(wake), resume };
    };
    return { companyId, children, finish, receive, userId, app };
  }

  it("waits for all 22, includes the final report and explains the omission on both turns", async () => {
    const numbers = Array.from({ length: 22 }, (_, i) => i + 1);
    const f = await family(22, numbers);
    for (const n of numbers.slice(0, -1)) await f.finish(n);
    expect(await pg.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.reason, "issue_children_completed")))).toHaveLength(0);
    const { contextSnapshot, wake, prompt, resume } = await f.receive(() => f.finish(22));
    const notice = "2 more child issues ended; their summaries are not shown.";
    expect.soft(wake.childIssueSummaries.map(c => c.summary)).toEqual(numbers.slice(2).reverse().map(n => `Report ${n}`));
    expect.soft(contextSnapshot).toMatchObject({ childIssueSummaryTruncated: true, childIssueSummaryOmittedCount: 2 });
    expect.soft(prompt).toContain("Report 22");
    expect.soft(prompt).toContain(notice);
    const compact = resume(wake);
    expect.soft(compact).toContain("Report 22");
    expect.soft(compact).toContain(notice);
    const legacy = { ...wake };
    Reflect.deleteProperty(legacy, "childIssueSummaryOmittedCount");
    expect(renderPaperclipWakePrompt(legacy)).toContain("[child issue summaries truncated]");
    expect(resume(legacy)).toContain('"childResultsTruncated":true');
  }, 60_000);

  it("keeps the lowest number finishing last, using end times rather than edits and falling back for old rows", async () => {
    const f = await family(21, [1]);
    const child = (n: number) => and(eq(issues.companyId, f.companyId), eq(issues.id, f.children[n - 1]!.id));
    await pg.db.update(issues).set({ completedAt: null, updatedAt: new Date("2025-02-02") }).where(child(2));
    await pg.db.update(issues).set({ status: "cancelled", completedAt: null, cancelledAt: new Date("2024-12-31"),
      updatedAt: new Date("2025-02-03") }).where(child(19));
    const stageId = randomUUID(), reviewer = { type: "user", userId: f.userId };
    await pg.db.update(issues).set({
      status: "in_review", assigneeUserId: f.userId,
      executionPolicy: { stages: [{ id: stageId, type: "review", participants: [reviewer] }] },
      executionState: { status: "pending", currentStageId: stageId, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: reviewer, returnAssignee: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null },
    }).where(child(1));
    const review = "## Review: APPROVED";
    const { wake, prompt } = await f.receive(() => request(f.app).post(`/api/issues/${f.children[0]!.id}/comments`).send({ body: review }).expect(201));
    expect(wake.childIssueSummaries).toHaveLength(20);
    expect(wake.childIssueSummaries.slice(0, 2)).toMatchObject([{ summary: review }, { identifier: f.children[1]!.identifier }]);
    expect(wake.childIssueSummaries.map(c => c.identifier)).not.toContain(f.children[18]!.identifier);
    expect(prompt).toContain("1 more child issue ended; its summary is not shown.");
  });

  it("keeps the triggering cancellation even when other rows have a later or equal timestamp", async () => {
    const f = await family(21, [21]);
    await pg.db.update(issues).set({ completedAt: new Date("2099-01-01") })
      .where(and(eq(issues.companyId, f.companyId), eq(issues.status, "done")));
    const { wake } = await f.receive(() => f.finish(21, "cancelled"));
    expect(wake.childIssueSummaries).toHaveLength(20);
    expect(wake.childIssueSummaries).toContainEqual(expect.objectContaining({ summary: "Report 21", status: "cancelled" }));
  });

  it("includes both results for near-simultaneous completion and cancellation", async () => {
    const f = await family(22, [21, 22]);
    const { wake } = await f.receive(() => Promise.all([f.finish(21), f.finish(22, "cancelled")]));
    expect(wake.childIssueSummaries.slice(0, 2)).toEqual(expect.arrayContaining([
      expect.objectContaining({ summary: "Report 21", status: "done" }),
      expect.objectContaining({ summary: "Report 22", status: "cancelled" }),
    ]));
  });

  it.each(["parent_wake", "parent_dependency_wake"])("delivers the last worker's own result in a 22-child %s", async effectKind => {
    const { db } = pg;
    const { companyId, children, receive } = await family(22, [22]);
    const { id: issueId, parentId } = children[21]!;
    const workerId = randomUUID(), runId = randomUUID();
    const resultId = randomUUID(), assessmentId = randomUUID();
    const summary = "The last worker submitted its result without a comment.";
    await db.insert(agents).values({ id: workerId, companyId, name: "Finisher", role: "engineer", status: "idle" });
    const [child] = await db.update(issues).set({ status: "in_progress", assigneeAgentId: workerId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).returning();
    const priorStatusVersion = child!.statusVersion;
    if (effectKind === "parent_dependency_wake") {
      await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: parentId, type: "blocks" });
      await db.update(issues).set({ status: "blocked" }).where(and(eq(issues.companyId, companyId), eq(issues.id, parentId)));
    }

    // The last child has an accepted native result, not a closing comment.
    const { row: contract } = await ensureNativeCompletionContract({ db, companyId, issue: child!, actorId: workerId });
    const contractId = contract.id;
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, nativeIssueId: issueId, runtimeMode: "native",
      status: "succeeded", completionContractId: contractId, finishedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { result: { summary } }, canonicalSha256: resultId });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "turn_finished", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion,
      policyVersion: contract.policyVersion, assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "assessing", resultId, assessmentId });
    const decision = arbitrateNativeStatus({ agentId: workerId, priorIssueStatus: "in_progress", terminalState: "succeeded",
      workspaceFinalizeStatus: "succeeded", hasUnresolvedIssueBlockers: false, assessment: {
        objectiveClaimSatisfied: true, objectiveSatisfied: true, allCriteriaSatisfied: true, verificationPassed: true,
        hasFailedVerification: false, hasBlockingRemainingWork: false, reportedDisposition: "done", summary,
        contractRevisionMatches: true, criterionAssessments: [], verificationAssessments: [], verificationCaveats: [],
        acceptedEvidenceRefs: [], missingRequirements: [], rejectedEvidence: [], unverifiableEvidence: [],
        blocker: null, continuation: null, attentionRequests: [], ignoredAttentionRequests: [],
      } });
    const committed = await commitNativeStatusDecision({ db, companyId, issueId, runId, assessmentId, priorStatus: "in_progress",
      priorStatusVersion, priorDecisionId: null, decision });
    const [receipt] = await db.select().from(statusDecisionEffects).where(and(eq(statusDecisionEffects.companyId, companyId),
      eq(statusDecisionEffects.decisionId, committed.decision.id), eq(statusDecisionEffects.effectKind, effectKind)));
    const [intent] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.id, receipt!.targetId!)));
    const { contextSnapshot, wake, prompt, resume } = await receive(() => heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId }));
    for (const payload of [intent!.payload, intent!.payload?._paperclipWakeContext, receipt!.payload, contextSnapshot]) {
      expect(payload).toMatchObject({ completedChildIssueId: issueId, childIssueSummaryTruncated: true,
        childIssueSummaryOmittedCount: 2, childIssueSummaries: expect.arrayContaining([expect.objectContaining({ id: issueId, summary })]) });
    }
    expect(wake.childIssueSummaries).toHaveLength(20);
    expect(wake.childIssueSummaries[0]).toMatchObject({ id: issueId, summary });
    for (const text of [prompt, resume(wake)]) {
      expect(text).toContain(summary);
      expect(text).toContain("2 more child issues ended; their summaries are not shown.");
    }
  });

  it("preserves the complete issue-number window, shape and text at exactly 20", async () => {
    const f = await family(20, [1]);
    const { contextSnapshot, wake, prompt, resume } = await f.receive(() => f.finish(1));
    expect(contextSnapshot.childIssueSummaryTruncated).toBe(false);
    for (const payload of [contextSnapshot, wake]) expect(payload).not.toHaveProperty("childIssueSummaryOmittedCount");
    const results = f.children.map(({ id, identifier, title }, i) => ({ id, identifier, title, status: "done", priority: "medium",
      summary: i === 0 ? "Report 1" : null }));
    expect(contextSnapshot.childIssueSummaries).toEqual(results.map(result => ({ ...result, displayStatus: "done",
      updatedAt: expect.any(String), assigneeAgentId: null, assigneeUserId: null })));
    expect(resume(wake)).toBe(JSON.stringify({ messages: [], childResults: results }));
    expect(prompt.split("Direct child issue summaries:\n")[1]?.split("\n\n")[0]).toBe(results.map(c =>
      `- ${c.identifier} ${c.title} (done)${c.summary ? `\n  ${c.summary}` : ""}`).join("\n"));
  });
});

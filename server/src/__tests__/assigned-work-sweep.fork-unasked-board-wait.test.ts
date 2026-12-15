// test-budget:allow-standalone-db: fork-only caught RED; the owning suites (assigned-work-invariant.test.ts, heartbeat-process-recovery.helper.ts) are upstream files that fork cases may not extend
// Fork-only: a run that ends waiting for a board response, with no open card asking a person
// for it, is not a wait the board holds. The assigned-work report lists it as an unheld
// violation, and the sweep still starts no turn for it.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issueComments, issues, statusDecisions,
} from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("assigned-work report: a board response wait no card asks for", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const wakeupRequestId = randomUUID(), commentId = randomUUID(), contractId = randomUUID();
  const issuePrefix = `U${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;
  const contractSha = `unasked-board-contract-${runId}`;
  const request = "Read only this newly attached TXT. Report Object, Accent color and Count. Keep the task open; no other work.";

  beforeAll(async () => {
    fixture = await startEmbeddedPostgresTestDatabase("unasked-board-wait-");
    db = createDb(fixture.connectionString);
    const now = new Date();
    const sourceAt = new Date(Date.now() - 1_000);
    await db.insert(authUsers).values({ id: "responsible-user", name: "Responsible User",
      email: "responsible-user@example.test", emailVerified: true, createdAt: now, updatedAt: now });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix,
      defaultResponsibleUserId: "responsible-user", requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "responsible-user",
      status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "CodexCoder", role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(agentWakeupRequests).values({ id: wakeupRequestId, companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "issue_commented", status: "completed", runId, claimedAt: sourceAt, finishedAt: now,
      requestedByActorType: "user", requestedByActorId: "responsible-user", payload: { issueId, commentId } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment",
      triggerDetail: "system", status: "succeeded", wakeupRequestId, livenessState: "advanced",
      contextSnapshot: { issueId, taskId: issueId, source: "native_status_decision", wakeCommentIds: [commentId] },
      startedAt: sourceAt, finishedAt: now, updatedAt: now });
    await db.insert(issues).values({ id: issueId, companyId, title: "Answer the attached file", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, checkoutRunId: runId, responsibleUserId: "responsible-user",
      issueNumber: 1, identifier: `${issuePrefix}-1`, startedAt: sourceAt });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user",
      authorUserId: "responsible-user", body: request, createdAt: sourceAt, updatedAt: sourceAt });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v4", risk: "low",
      completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: request, criteria: [{ id: "objective", requirement: request }] },
      canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test" });
    const runnerInstanceId = randomUUID();
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: runId,
      completionContractId: contractId, completionContractSha256: contractSha, runnerInstanceId })
      .where(eq(heartbeatRuns.id, runId));
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId: runId,
      completionContractId: contractId, completionContractSha256: contractSha, sourceInstanceId: runnerInstanceId,
      controlPlaneSourceInstanceId: `board-control-${runId}` });
    await port.completeRun({
      result: {
        schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded",
        summary: "Object: lighthouse. Accent color: amber. Count: 63.",
        continuation: { kind: "response_wake", summary: "Task remains open per the latest comment; wait for the next response.",
          idempotencyKey: `board-wait-${runId}` },
        completionClaim: { contractRevision: "1", objectiveSatisfied: true,
          criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [],
      },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed",
        reportedWorkDisposition: "yielded" },
    });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
  }, 60_000);
  afterAll(async () => { await fixture?.cleanup(); });

  it("reports the wait as an unheld violation and starts no turn for it", async () => {
    expect(await db.select({ reasonCode: statusDecisions.reasonCode, applicationState: statusDecisions.applicationState })
      .from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .toEqual([{ reasonCode: "board_response_waiting", applicationState: "applied" }]);
    const enqueued: string[] = [];
    const sweep = assignedWorkSweep(db, { enqueueWakeup: async (id) => { enqueued.push(id); return null; },
      now: () => new Date(Date.now() + 3 * 60 * 60 * 1000) });
    const report = await sweep.report(companyId);
    expect(report.heldTasks).toEqual([]);
    expect(report.heldForBoardWaitsByReason).toEqual({});
    expect(report.violations).toEqual({ board_response_unasked: 1 });
    expect(report.sample).toEqual([{ identifier: `${issuePrefix}-1`, status: "in_progress", reason: "board_response_unasked" }]);
    const check = await sweep.checkIssue({ companyId, issueId });
    expect(check?.verdict).toEqual({ kind: "ok", clause: "waiting", reason: "board_response" });
    expect(enqueued).toEqual([]);
  });
});

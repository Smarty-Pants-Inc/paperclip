import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  completionContracts,
  heartbeatRuns,
  issueComments,
  issueThreadInteractions,
  issues,
  nativeRunResults,
  statusDecisionEffects,
  statusDecisions,
  workAssessments,
} from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import {
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../vendor/paperclip-runner/testing.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// The Pi driver's typed policy refusal at turn/failed. Only a driver-typed
// refusal carries this provider code; an ordinary provider 400 does not.
const policyFailure = {
  code: "provider_policy_refusal",
  message: "Provider declined this request.",
  providerFailure: {
    schema: "paperclip.provider-failure.v1",
    provider: "pi_rpc",
    phase: "turn",
    category: "invalid_request",
    message: "Provider declined this request.",
    providerCode: "provider_policy_refusal",
    retryability: "requires_action",
  },
};

type Scenario = "in_review" | "in_progress";

describeEmbeddedPostgres("a Pi policy refusal on a task already in review", () => {
  const fixture = nativeRestartFixture();

  async function seedRefusedCommentRun(scenario: Scenario) {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const { db, issueId, runId, native, preparedProfile } = await fixture.seedRun(randomUUID());
    const userId = randomUUID();
    const commentId = randomUUID();
    await db.insert(authUsers).values({
      id: userId,
      name: "Owner",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "owner",
    });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "fixture/model" } }).where(eq(agents.id, agentId));

    let [issue] = await db.update(issues)
      .set({ responsibleUserId: userId, createdByUserId: userId })
      .where(eq(issues.id, issueId))
      .returning();

    let reviewInteractionId: string | null = null;
    if (scenario === "in_review") {
      // A completed worker turn requested a native completion review: the task
      // moved to in_review and a pending review card addressed to a person owns
      // the next action. This mirrors a status decision committed by a prior run.
      const sourceRunId = randomUUID();
      const contractId = randomUUID();
      const resultId = randomUUID();
      const assessmentId = randomUUID();
      const decisionId = randomUUID();
      reviewInteractionId = randomUUID();
      const [{ statusVersion }] = await db.select({ statusVersion: issues.statusVersion })
        .from(issues).where(eq(issues.id, issueId));
      const nextStatusVersion = Number(statusVersion) + 1;
      await db.insert(completionContracts).values({
        id: contractId,
        companyId,
        issueId,
        revision: 90,
        schemaVersion: "paperclip.completion-contract.v1",
        policyVersion: "fixture",
        risk: "low",
        completionAuthority: "agent",
        incompleteCriteriaPolicy: "block",
        contractJson: {},
        canonicalSha256: contractId,
        createdByActorType: "system",
        createdByActorId: "fixture",
      });
      await db.insert(heartbeatRuns).values({
        id: sourceRunId,
        companyId,
        agentId,
        nativeIssueId: issueId,
        runtimeMode: "native",
        status: "succeeded",
        finishedAt: new Date(),
        invocationSource: "assignment",
        triggerDetail: "system",
        completionContractId: contractId,
        completionContractSha256: contractId,
      });
      await db.insert(nativeRunResults).values({
        id: resultId,
        companyId,
        issueId,
        runId: sourceRunId,
        completionContractId: contractId,
        serverFingerprint: resultId,
        schemaStatus: "accepted",
        resultJson: {},
        canonicalSha256: resultId,
      });
      await db.insert(workAssessments).values({
        id: assessmentId,
        companyId,
        issueId,
        runId: sourceRunId,
        contractId,
        resultId,
        triggerKind: "native_result",
        triggerActorCompanyId: companyId,
        priorIssueStatus: "in_progress",
        priorStatusVersion: Number(statusVersion),
        policyVersion: "fixture",
        assessmentJson: {},
        inputDigest: assessmentId,
      });
      await db.insert(statusDecisions).values({
        id: decisionId,
        companyId,
        issueId,
        runId: sourceRunId,
        assessmentId,
        decisionVersion: nextStatusVersion,
        policyVersion: "fixture",
        fromStatus: "in_progress",
        toStatus: "in_review",
        reasonCode: "completion_review_required",
        decisionJson: {
          statusAction: "in_review",
          toStatus: "in_review",
          reasonCode: "completion_review_required",
          unblockDescriptor: null,
          effects: [{ kind: "bind_reviewer", prompt: "Review the completed work.", ownerUserId: userId }],
          priorStatusVersion: Number(statusVersion),
          projectedStatusVersion: nextStatusVersion,
        },
        decisionDigest: decisionId,
        applicationState: "applied",
        appliedAt: new Date(),
      });
      [issue] = await db.update(issues).set({
        status: "in_review",
        statusVersion: nextStatusVersion,
        lastStatusDecisionId: decisionId,
      }).where(eq(issues.id, issueId)).returning();
      await db.insert(issueThreadInteractions).values({
        id: reviewInteractionId,
        companyId,
        issueId,
        kind: "request_confirmation",
        status: "pending",
        continuationPolicy: "wake_assignee",
        requestedResolverPolicy: "human_only",
        effectiveResolverPolicy: "human_only",
        resolverPolicyProvenance: "explicit",
        sourceRunId,
        createdByAgentId: agentId,
        addresseeUserId: userId,
        title: "Review requested",
        summary: "Review the completed work.",
        payload: {
          version: 1,
          prompt: "Review the completed work.",
          acceptLabel: "Approve completion",
          rejectLabel: "Continue work",
          supersedeOnUserComment: false,
          target: { type: "custom", key: "native_completion_review", revisionId: decisionId, label: "Completion decision" },
        },
      });
    }

    // A person comments on the task. The native review card is not superseded by
    // a person's comment, and the comment wakes an ordinary assignee run that
    // carries the issue's comment wake context (no native review assignment).
    const [comment] = await db.insert(issueComments).values({
      id: commentId,
      companyId,
      issueId,
      authorUserId: userId,
      authorType: "user",
      origin: "comment",
      body: "Please also check the summary before finishing.",
    }).returning();
    const expired = await issueThreadInteractionService(db).expireRequestConfirmationsSupersededByComment(
      issue!,
      comment!,
      { userId },
    );
    expect(expired).toEqual([]);

    const reviewBefore = reviewInteractionId
      ? ((await issueService(db).listReviewAttention(companyId, [issue!])).get(issueId) ?? null)
      : null;

    // The in_review scenario also stores the earlier run's revision-90 contract for this task,
    // so read the contract this run is bound to, not any contract of the task.
    const [boundRun] = await db.select({ completionContractId: heartbeatRuns.completionContractId })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [contract] = await db.select().from(completionContracts)
      .where(eq(completionContracts.id, boundRun!.completionContractId!));
    const { normalizedSessionId: sessionId, runnerInstanceId: sourceInstanceId, turnId } = native;
    const execution = buildNativeExecutionInput({
      companyId,
      runId,
      agentId,
      issue: issue!,
      taskPrompt: "Continue the task from the person's comment.",
      workspace: { id: runId, cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: sessionId,
      provider: "pi_rpc",
      model: "fixture/model",
      runtimeContext: nativeRuntimeContextFixture(),
      completionContract: {
        id: contract!.id,
        sha256: contract!.canonicalSha256,
        schemaVersion: contract!.schemaVersion,
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }),
      },
    });
    await db.update(heartbeatRuns).set({
      driverKind: "pi_rpc",
      responsibleUserId: userId,
      invocationSource: "automation",
      triggerDetail: "system",
      contextSnapshot: {
        issueId,
        taskId: issueId,
        commentId,
        wakeCommentId: commentId,
        source: "issue.comment",
        wakeReason: "issue_commented",
      },
      runnerProfileJson: { ...preparedProfile, provider: "pi_rpc", nativeExecutionInput: execution },
    }).where(eq(heartbeatRuns.id, runId));

    const identity = { companyId, agentId, runId, issueId, sessionId };
    const port = new PaperclipControlPlanePort(db, {
      ...identity,
      completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256,
      sourceInstanceId,
      controlPlaneSourceInstanceId: randomUUID(),
    });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
    for (const sourceSeq of [1, 2]) {
      expect((await port.appendEvent({
        schema: "paperclip.prp.event.v1",
        schemaVersion: 1,
        sourceKind: "runner",
        sourceInstanceId,
        runId,
        normalizedSessionId: sessionId,
        turnId,
        sourceSeq,
        sourceEventId: `${sourceInstanceId}:${runId}:${sourceSeq}`,
        priority: 0,
        emittedAt: new Date().toISOString(),
        eventType: sourceSeq === 1 ? "turn.started" : "turn.failed",
        payload: sourceSeq === 1 ? {} : { status: "failed", error: policyFailure },
      })).disposition).toBe("committed");
    }
    await port.completeRun({
      turnId,
      callerResultId: randomUUID(),
      result: {
        ...CONTROL_PLANE_CONFORMANCE_RESULT,
        reportedWorkDisposition: "needs_review",
        summary: "The comment turn failed.",
        evidence: [],
        verification: [],
        attentionRequests: [],
        completionClaim: {
          contractRevision: native.completionContract.revision,
          objectiveSatisfied: false,
          criteria: [{ criterionId: "objective", status: "unknown", evidenceRefs: [] }],
          remainingWork: [{ description: "Continue the task", blocksCompletion: true }],
        },
      },
      terminal: {
        ...CONTROL_PLANE_CONFORMANCE_TERMINAL,
        runTerminalState: "failed",
        turnTerminalState: "failed",
        reportedWorkDisposition: "needs_review",
      },
    });

    for (let pass = 0; pass < 2; pass++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    }

    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const decision = decisions[0]!;
    const effects = await db.select().from(statusDecisionEffects).where(eq(statusDecisionEffects.decisionId, decision.id));
    const retries = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `native-status:${decision.id}:retry`),
    ));
    const interactionRows = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
    const reviewRow = reviewInteractionId
      ? interactionRows.find(row => row.id === reviewInteractionId) ?? null
      : null;
    const listedInteractions = await issueThreadInteractionService(db).listForIssue(issueId, task!);
    const listedReview = reviewInteractionId
      ? listedInteractions.find(interaction => interaction.id === reviewInteractionId) ?? null
      : null;
    const reviewAttention = (await issueService(db).listReviewAttention(companyId, [task!])).get(issueId) ?? null;
    const presentation = await taskInterruptionPresentation(db, task!);
    const feed = await attentionService(db).list(companyId, { userId, view: "all" });
    const feedItems = feed.items
      .filter(item => item.relatedIssue?.id === issueId || item.subject.id === issueId || item.subject.id === reviewInteractionId)
      .map(item => ({
        sourceKind: item.sourceKind,
        subjectKind: item.subject.kind,
        subjectId: item.subject.id,
        dedupKey: item.dedupKey,
        whyNow: item.whyNow,
        resolverAudience: item.resolverAudience,
      }));
    const interactionCardInFeed = feedItems.some(item =>
      item.sourceKind === "issue_thread_interaction" && item.subjectId === reviewInteractionId
    );
    const report = {
      scenario,
      task: {
        status: task!.status,
        statusVersion: Number(task!.statusVersion),
        unblockDescriptor: task!.unblockDescriptor,
      },
      run: { status: run!.status, errorCode: run!.errorCode, providerFailure: run!.resultJson?.providerFailure },
      decision: { reasonCode: decision.reasonCode, toStatus: decision.toStatus, effects: effects.map(e => e.effectKind) },
      review: reviewInteractionId ? {
        before: reviewBefore,
        rowStatus: reviewRow?.status ?? null,
        listedStatus: listedReview?.status ?? null,
        inReviewAttention: reviewAttention?.paths.some(path => path.kind === "interaction" && path.ref === reviewInteractionId) ?? false,
        interactionCardInFeed,
        reviewAttention,
      } : null,
      blocker: task!.unblockDescriptor,
      retry: { offered: presentation?.canRetry ?? null, presentation },
      feedItems,
      retries: retries.length,
    };
    return { db, issueId, userId, reviewInteractionId, task: task!, decision, effects, presentation, report };
  }

  it("RED: a refusal on an In review task keeps the task In review with its review attention path", async () => {
    const result = await seedRefusedCommentRun("in_review");
    const report = JSON.stringify(result.report, null, 2);
    console.log(report);
    expect.soft(result.report.review?.before, report).toMatchObject({ state: "covered" });
    expect.soft(result.report.review?.before?.paths.some((path: { kind: string; ref: string }) => path.kind === "interaction" && path.ref === result.reviewInteractionId), report).toBe(true);
    expect.soft(result.task.status, report).toBe("in_review");
    expect.soft(result.task.unblockDescriptor, report).toBeNull();
    expect.soft(result.report.review?.rowStatus, report).toBe("pending");
    expect.soft(result.report.review?.listedStatus, report).toBe("pending");
    expect.soft(result.report.review?.inReviewAttention, report).toBe(true);
    expect.soft(result.report.review?.interactionCardInFeed, report).toBe(true);
    expect.soft(result.report.review?.reviewAttention, report).toMatchObject({ state: "covered" });
    expect.soft(result.decision.reasonCode, report).toBe("provider_policy_refusal");
    expect.soft(result.effects.filter(effect => effect.effectKind === "bind_blocker"), report).toEqual([]);
  });

  it("control: the same refusal on an In progress task blocks for the board with no Retry", async () => {
    const result = await seedRefusedCommentRun("in_progress");
    const report = JSON.stringify(result.report, null, 2);
    console.log(report);
    expect(result.task.status, report).toBe("blocked");
    expect(result.task.unblockDescriptor, report).toMatchObject({ owner: "board" });
    expect(result.task.unblockDescriptor?.action ?? "", report).toMatch(/provider refused the task.s text/i);
    expect(result.decision.reasonCode, report).toBe("provider_policy_refusal");
    expect(result.effects.filter(effect => effect.effectKind === "bind_blocker"), report).toHaveLength(1);
    expect(result.presentation, report).toMatchObject({
      canRetry: false,
      providerFailure: { providerCode: "provider_policy_refusal" },
    });
    expect(result.report.retries, report).toBe(0);
  });
});

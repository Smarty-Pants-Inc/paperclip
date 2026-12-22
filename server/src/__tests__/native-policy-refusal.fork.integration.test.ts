import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, heartbeatRuns,
  issueComments, issues, issueTreeHolds, statusDecisionEffects, statusDecisions } from "@paperclipai/db";
import { attentionService } from "../services/attention.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { admitPersonStop } from "../services/native-runtime/native-person-stop-delivery.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

const FLAGGED = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";

// Pi's first turn, captured at turn/completed with a synthetic provider. Only
// rawStopReason=refusal carries this code; an ordinary 400 is not a refusal.
const failures = {
  policy: { code: "provider_policy_refusal", message: "Provider declined this request.", providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
    message: "Provider declined this request.", providerCode: "provider_policy_refusal", retryability: "requires_action" } },
  // OpenAI's own words for a request it stopped. The Pi driver types them by the same sentence.
  flag: { code: "provider_policy_refusal", message: FLAGGED, providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
    message: FLAGGED, providerCode: "provider_policy_refusal", retryability: "requires_action" } },
  ordinary: { code: "pi_provider_error", message: '400 {"error":{"type":"invalid_request_error"}}', providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request",
    message: '400 {"error":{"type":"invalid_request_error"}}', retryability: "requires_action" } },
  overload: { code: "pi_provider_error", message: '529 {"error":{"type":"overloaded_error"}}', providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "overloaded",
    message: '529 {"error":{"type":"overloaded_error"}}', retryability: "transient" } },
  model: { code: "pi_provider_error", message: '404 {"error":{"code":"model_not_found"}}', providerFailure: {
    schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "model_unavailable",
    message: '404 {"error":{"code":"model_not_found"}}', retryability: "requires_action" } },
};

describeEmbeddedPostgres("a provider refused the first task turn", () => {
  const fixture = nativeRestartFixture();
  // Put the task on hold at a known boundary, with or without a new request from a person.
  const lateHolds = {
    "flag, then blocked": ["blocked", "saved"],
    "flag, then backlog": ["backlog", "saved"],
    "flag, then in review": ["in_review", "saved"],
    "flag, blocked in the queue": ["blocked", "queued"],
    "flag, blocked, then a person's message": ["blocked", "queued", true],
    "flag, blocked before claim": ["blocked", "claim"],
    "flag, backlog before claim": ["backlog", "claim"],
    "flag, in review before claim": ["in_review", "claim"],
    "flag, blocked then a message before claim": ["blocked", "claim", true],
    "flag, backlog then a message before claim": ["backlog", "claim", true],
    "flag, in review then a message before claim": ["in_review", "claim", true],
    "flag, blocked before checkout": ["blocked", "checkout"],
    "flag, backlog before checkout": ["backlog", "checkout"],
    "flag, in review before checkout": ["in_review", "checkout"],
    "flag, blocked then a message before checkout": ["blocked", "checkout", true],
    "flag, backlog then a message before checkout": ["backlog", "checkout", true],
    "flag, in review then a message before checkout": ["in_review", "checkout", true],
    "flag, blocked before dispatch": ["blocked", "dispatch"],
    "flag, backlog before dispatch": ["backlog", "dispatch"],
    "flag, in review before dispatch": ["in_review", "dispatch"],
    "flag, blocked then a message before dispatch": ["blocked", "dispatch", true],
    "flag, backlog then a message before dispatch": ["backlog", "dispatch", true],
    "flag, in review then a message before dispatch": ["in_review", "dispatch", true],
  } as const;
  const continues = ["after output", "second call", "after tool", "after text", "reasoning", "usage report", "incomplete usage",
    "ordinary", "overload", "other turn", "flag", ...Object.keys(lateHolds) as (keyof typeof lateHolds)[]] as const;
  // A first flag never starts work on a task that something else holds, or that another run has taken over.
  const heldFlags = { "flag, blocked": "blocked", "flag, backlog": "backlog", "flag, in review": "in_review",
    "flag, paused": "in_progress", "flag, taken over": "in_progress" } as const;
  const heldNames = Object.keys(heldFlags) as (keyof typeof heldFlags)[];
  it.each(["policy", "zero output", "earlier turn", ...continues, "model", "new owner", "board block", "Stop", "flag again", ...heldNames] as const)("commits one decision: %s", async scenario => {
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const { db, issueId, runId, native, preparedProfile } = await fixture.seedRun(randomUUID());
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultDecisionOwnerUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "fixture/model" } }).where(eq(agents.id, agentId));
    const [issue] = await db.update(issues).set({ responsibleUserId: userId, createdByUserId: userId }).where(eq(issues.id, issueId)).returning();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const { normalizedSessionId: sessionId, runnerInstanceId: sourceInstanceId, turnId } = native;
    const execution = buildNativeExecutionInput({ companyId, runId, agentId, issue: issue!, taskPrompt: "Prepare the report.",
      workspace: { id: runId, cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: sessionId,
      provider: "pi_rpc", model: "fixture/model", runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: contract!.schemaVersion,
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", responsibleUserId: userId,
      runnerProfileJson: { ...preparedProfile, provider: "pi_rpc", nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    if (scenario === "flag again") {
      // This run is the one automatic continuation of a turn that failed before it.
      const wake = { companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_status_changed", requestedByActorType: "system" as const };
      const [intent] = await db.insert(agentWakeupRequests).values({ ...wake, status: "completed", requestedByActorId: "native-status-committer",
        payload: { issueId, retryCause: "native_run_failed" } }).returning();
      const [receipt] = await db.insert(agentWakeupRequests).values({ ...wake, status: "claimed", runId,
        requestedByActorId: `native-status-wake-dispatch:${intent!.id}`, payload: { issueId } }).returning();
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await db.update(heartbeatRuns).set({ wakeupRequestId: receipt!.id,
        contextSnapshot: { ...current!.contextSnapshot, nativeStatusWakeIntentId: intent!.id } }).where(eq(heartbeatRuns.id, runId));
    }
    const identity = { companyId, agentId, runId, issueId, sessionId };
    const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contract!.canonicalSha256, sourceInstanceId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ identity, backendKind: "runner", sourceInstanceId });
    const error = scenario === "ordinary" || scenario === "overload" || scenario === "model" || scenario === "flag" ? failures[scenario]
      : scenario.startsWith("flag") ? failures.flag : failures.policy;
    let sourceSeq = 0;
    const append = async (eventType: PrpEvent["eventType"], payload: Record<string, unknown>,
      eventTurn = scenario === "other turn" ? "other" : turnId) => {
      sourceSeq++;
      expect((await port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId,
        runId, normalizedSessionId: sessionId, turnId: eventTurn, eventType, payload,
        sourceSeq, sourceEventId: `${sourceInstanceId}:${runId}:${sourceSeq}`, priority: 0, emittedAt: new Date().toISOString(),
      })).disposition).toBe("committed");
    };
    // The proxy reports totals so far in this turn, not the last call's tokens.
    const usage = (requests: number, outputTokens: number, eventTurn = turnId) => {
      const runDelta = { requests, inputTokens: 128 * requests, outputTokens, cacheReadTokens: 0, cacheWriteTokens: 0,
        activeSeconds: 0, providerCostUsd: 0 };
      if (scenario === "usage report") return append("usage.reported", { provider: "pi_rpc", model: "fixture/model", cumulative: runDelta, runDelta, runDeltaAvailable: true }, eventTurn);
      return append("item.completed", { kind: "usage", usage: { total: runDelta, runDelta, runDeltaComplete: scenario !== "incomplete usage" } }, eventTurn);
    };
    if (scenario === "earlier turn") {
      await append("turn.started", {}, "earlier");
      await usage(1, 12, "earlier");
      await append("turn.completed", {}, "earlier");
    }
    await append("turn.started", {});
    if (scenario === "after output" || scenario === "usage report") await usage(1, 5_246);
    if (scenario === "zero output" || scenario === "incomplete usage") await usage(1, 0);
    if (scenario === "second call") await usage(2, 0);
    if (scenario === "reasoning") await append("item.delta", { kind: "reasoning", channel: "summary", text: "Checking" });
    if (scenario === "after text") await append("item.completed", { kind: "agentMessage", text: "Started the report.", channel: "progress" });
    if (scenario === "after tool") {
      const tool = { schema: "paperclip.tool.execution.v1", executionId: randomUUID(), transport: "builtin", operation: "read", name: "read",
        output: null, outputBytes: 0, outputTruncated: false, outputDigest: null };
      await append("tool.execution.started", { ...tool, status: "running" });
      await append("tool.execution.completed", { ...tool, status: "completed" });
    }
    await append("turn.failed", { status: "failed", error });
    await port.completeRun({ turnId, callerResultId: randomUUID(), result: { ...CONTROL_PLANE_CONFORMANCE_RESULT,
      reportedWorkDisposition: "needs_review", summary: "The first turn failed.", evidence: [], verification: [], attentionRequests: [],
      completionClaim: { contractRevision: native.completionContract.revision, objectiveSatisfied: false,
        criteria: [{ criterionId: "objective", status: "unknown", evidenceRefs: [] }],
        remainingWork: [{ description: "Prepare the report", blocksCompletion: true }] } },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, runTerminalState: "failed", turnTerminalState: "failed", reportedWorkDisposition: "needs_review" } });
    if (scenario === "new owner") await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: userId }).where(eq(issues.id, issueId));
    const board = { owner: "board" as const, action: "Wait for sign-off." };
    if (scenario === "board block") await db.update(issues).set({ status: "blocked", unblockDescriptor: board }).where(eq(issues.id, issueId));
    if (scenario === "Stop") {
      const [running] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(await admitPersonStop(db, running!, { pressedAt: new Date().toISOString(), userId, requestId: null }))
        .toMatchObject({ kind: "finalization" });
    }
    const heldStatus = heldNames.some(name => name === scenario) ? heldFlags[scenario as keyof typeof heldFlags] : null;
    if (heldStatus && heldStatus !== "in_progress") {
      await db.update(issues).set({ status: heldStatus, ...(heldStatus === "blocked" ? { unblockDescriptor: board } : {}) }).where(eq(issues.id, issueId));
    }
    if (scenario === "flag, paused") await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause", status: "active" });
    if (scenario === "flag, taken over") {
      // Another run claims the task after the finalizer read it and before the locked decision. Its claim changes no status version.
      const successor = randomUUID();
      await db.insert(heartbeatRuns).values({ id: successor, companyId, agentId, status: "queued", contextSnapshot: { issueId, taskId: issueId } });
      const trigger = `taken_over_${successor.replaceAll("-", "")}`;
      await db.execute(sql.raw(`create function ${trigger}() returns trigger language plpgsql as $$begin
        update issues set execution_run_id = '${successor}' where id = '${issueId}';
        return NEW; end $$`));
      await db.execute(sql.raw(`create trigger ${trigger} after update of phase on native_run_finalizations for each row
        when (NEW.run_id = '${runId}' and NEW.phase = 'arbitrating') execute function ${trigger}()`));
    }
    for (let pass = 0; pass < 2; pass++) await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    if (scenario !== "other turn") expect(run!.resultJson?.providerFailure).toMatchObject(error.providerFailure);
    const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    expect(decisions).toHaveLength(1);
    const decision = decisions[0]!;
    const effects = await db.select().from(statusDecisionEffects).where(eq(statusDecisionEffects.decisionId, decision.id));
    const retries = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `native-status:${decision.id}:retry`)));
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    if (continues.some(name => name === scenario)) {
      expect(decision.reasonCode).toBe("run_failed_partial_evidence_preserved");
      expect(retries).toHaveLength(1);
      expect(task!.status).toBe("in_progress");
      if (scenario === "after output") {
        expect(retries[0]?.payload).toMatchObject({ retryCause: "native_run_failed" });
        const [blocked] = await db.update(issues).set({ status: "blocked", unblockDescriptor: board }).where(eq(issues.id, issueId)).returning();
        expect(await taskInterruptionPresentation(db, blocked!)).toMatchObject({ canRetry: true });
      }
      if (scenario === "flag" || scenario in lateHolds) {
        // Deliver the saved retry through the real dispatcher, to an agent that only prints a line.
        const [late, boundary, message] = scenario === "flag" ? [] : lateHolds[scenario as keyof typeof lateHolds];
        const [worker] = await db.select().from(agents).where(eq(agents.id, agentId));
        const hold = () => issueService(db).update(issueId, { status: late!, ...(late === "blocked" ? { unblockDescriptor: board } : {}) });
        try {
          await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath,
            args: ["-e", "console.log('continued')"], cwd: runtimeRoot } }).where(eq(agents.id, agentId));
          const queueOnly = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
          let held = false;
          let commentId: string | undefined;
          const parkOnce = async () => {
            if (held) return;
            held = true;
            await hold();
            if (!message) return;
            const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
              body: "Please go on." }).returning();
            commentId = comment!.id;
            await queueOnly.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
              payload: { issueId, commentId: comment!.id }, requestedByActorType: "user", requestedByActorId: userId,
              contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id,
                wakeReason: "issue_commented", source: "issue.comment" } });
          };
          if (boundary === "saved") await parkOnce();
          await queueOnly.dispatchPendingNativeStatusWakeups({ companyId, requestId: retries[0]!.id });
          if (boundary === "queued") await parkOnce();
          const heartbeat = heartbeatService(db, {
            beforeChatControlRecoveryCheck: async ({ stage }) => { if (stage === boundary) await parkOnce(); },
            ...(boundary === "checkout" ? { beforeRunAttempt: parkOnce } : {}),
          });
          await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
          await heartbeat.drainActiveRunExecutions();
          expect(held).toBe(Boolean(late));
          const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
            .filter(row => row.contextSnapshot?.issueId === issueId && row.id !== runId);
          const continued = runs.filter(row => row.contextSnapshot?.nativeStatusWakeIntentId === retries[0]!.id);
          if (message) {
            expect(commentId).toBeDefined();
            expect(runs.filter(row => row.contextSnapshot?.wakeCommentId === commentId))
              .toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("continued") }]);
            // Before claim the message joins the queued retry. After claim it needs a successor.
            if (boundary === "queued" || boundary === "claim") {
              expect(continued).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: commentId },
                stdoutExcerpt: expect.stringContaining("continued") }]);
              return;
            }
          }
          if (!late) {
            expect(continued).toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("continued") }]);
            return;
          }
          expect.soft(continued.map(row => ({ status: row.status, errorCode: row.errorCode, started: !!row.startedAt,
            output: !!row.stdoutExcerpt?.includes("continued") }))).toEqual([{ status: "cancelled", errorCode: "issue_not_in_progress",
              started: boundary === "checkout" || boundary === "dispatch", output: false }]);
          if (message) return;
          const [after] = await db.select().from(issues).where(eq(issues.id, issueId));
          expect(after).toMatchObject({ status: late, executionRunId: null, checkoutRunId: null, unblockDescriptor: late === "blocked" ? board : null });
        } finally {
          await db.update(agents).set({ adapterType: worker!.adapterType, adapterConfig: worker!.adapterConfig }).where(eq(agents.id, agentId));
        }
      }
      return;
    }
    expect.soft(retries.map(row => row.reason)).toEqual([]);
    if (heldStatus) {
      expect.soft(decision.reasonCode).toBe(scenario === "flag, taken over" ? "provider_failure_authority_superseded" : "provider_policy_refusal");
      // A paused task that is in progress gets the refusal's block, like any other typed refusal.
      if (scenario !== "flag, paused") expect(task).toMatchObject({ status: heldStatus, unblockDescriptor: heldStatus === "blocked" ? board : null });
      return;
    }
    if (scenario === "new owner" || scenario === "Stop" || scenario === "board block") {
      expect(task).toMatchObject(scenario === "board block" ? { status: "blocked", unblockDescriptor: board }
        : { status: "in_progress", assigneeUserId: scenario === "new owner" ? userId : null, unblockDescriptor: null });
      return;
    }
    expect.soft(effects.filter(e => e.effectKind === "bind_blocker")).toHaveLength(1);
    expect.soft(task).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    if (scenario === "model") {
      expect(decision.reasonCode).toBe("native_provider_model_rejected");
      expect(task!.unblockDescriptor?.action).toContain("Choose a supported model");
      return;
    }
    expect(await taskInterruptionPresentation(db, task!)).toMatchObject({ canRetry: false,
      providerFailure: { providerCode: "provider_policy_refusal" } });
    expect.soft(decision.reasonCode).toBe("provider_policy_refusal");
    expect.soft(task!.unblockDescriptor?.action ?? "").toMatch(/provider refused the task.s text.*change .*text or .*model.*fresh session/i);
    expect(task!.unblockDescriptor?.action ?? "").not.toMatch(/retry/i);
    const feed = await attentionService(db).list(companyId, { userId, view: "all" });
    expect(feed.items.filter(item => item.subject.id === issueId && item.sourceKind === "blocker_attention" &&
      item.dedupKey.startsWith("blocked-owner:"))).toMatchObject([{ whyNow: task!.unblockDescriptor?.action }]);
  });
});
